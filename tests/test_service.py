"""Offline pin for the HTTP + worker contract: the scenarios service/verify.py checks live on AWS.

The real FastAPI app, worker and store run against moto; ScriptedModel stands in for OpenAI and an
in-process invoker stands in for SQS and its event source mapping.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
from collections.abc import AsyncIterator, Mapping
from dataclasses import dataclass, field, replace
from typing import Any

import httpx
import pytest
from agents.testing import ScriptedModel, assistant_message, function_call

from agent_runs.adapters.agent import build_agent
from agent_runs.adapters.http import create_app, create_worker_app
from agent_runs.application.stores import Stores
from agent_runs.application.worker import Worker, WorkerJob
from agent_runs.config import Settings
from agent_runs.runs.model import RunStatus
from agent_runs.shared.errors import NotFound
from agent_runs.shared.ids import ChatId, ConversationId, OwnerId, RunId

FAST = Settings(
    table="t",
    queue_url="q",
    openai_secret="s",
    run_budget_s=60,
    flush_s=0.01,
    control_s=0.02,
    poll_s=0.01,
    poll_max_s=0.05,
    ping_s=0.3,
    heartbeat_s=0.05,
    stale_s=2.5,
    max_queue_s=0.5,
    max_hop_wait_s=2.0,
    max_active_runs=3,
    idle_close_s=0.6,
    idle_poll_s=0.05,
    stale_check_s=0.1,
)


@dataclass
class Harness:
    stores: Stores
    model: ScriptedModel
    settings: Settings
    tasks: list[asyncio.Task[RunStatus]] = field(default_factory=list)
    drop_jobs: bool = False  # simulate a job that waits in the queue and never reaches a worker
    kill_after_s: float | None = None  # simulate a worker killed mid-run
    repaired: list[str] = field(default_factory=list)  # conversations the worker checked for orphan calls
    client: httpx.AsyncClient = field(init=False)
    worker_client: httpx.AsyncClient = field(init=False)  # the worker function's app (POST /events)

    async def invoke(self, job: WorkerJob) -> None:
        assert WorkerJob.from_payload(json.loads(json.dumps(job.to_payload()))) == job  # payload round-trips
        if self.drop_jobs:
            return
        task = asyncio.create_task(self.worker.run(job))
        self.tasks.append(task)
        if self.kill_after_s is not None and job.kind == "start":
            asyncio.get_running_loop().call_later(self.kill_after_s, task.cancel)

    @property
    def worker(self) -> Worker:
        return Worker(
            self.stores, build_agent(self.model), self.settings, self.invoke, close_orphan_calls=self.repair
        )

    async def repair(self, conversation_id: str) -> list[str]:
        self.repaired.append(conversation_id)
        return []

    async def start(self, chat: str, q: str, owner: str = "alice") -> httpx.Response:
        return await self.client.post(f"/api/chats/{chat}/runs", json={"q": q}, headers={"x-owner": owner})

    async def stream_once(
        self, run_id: str, owner: str = "alice", after: int = 0
    ) -> list[tuple[int | None, dict[str, Any]]]:
        """One stream request: (seq, event) per frame; seq is None for frames outside the log (idle)."""
        r = await self.client.get(f"/api/runs/{run_id}/stream?after={after}", headers={"x-owner": owner})
        assert r.status_code == 200, r.text
        frames: list[tuple[int | None, dict[str, Any]]] = []
        for block in r.text.split("\n\n"):
            seq = next((int(x[4:]) for x in block.splitlines() if x.startswith("id: ")), None)
            data = next((x[6:] for x in block.splitlines() if x.startswith("data: ")), None)
            if data is not None:
                frames.append((seq, json.loads(data)))
        return frames

    async def status(self, run_id: str, owner: str = "alice") -> dict[str, Any]:
        r = await self.client.get(f"/api/runs/{run_id}", headers={"x-owner": owner})
        assert r.status_code == 200, r.text
        body: dict[str, Any] = r.json()
        return body

    async def stream(self, run_id: str, owner: str = "alice", after: int = 0) -> list[dict[str, Any]]:
        """What a client does (README Step 2): stream; on `idle`, poll the run's status until it has
        new events or has ended, then stream again from the last seq. Returns the log's events."""
        events: list[dict[str, Any]] = []
        async with asyncio.timeout(15):
            while True:
                frames = await self.stream_once(run_id, owner, after)
                for seq, event in frames:
                    if seq is not None:
                        after = seq
                        events.append(event)
                if not frames or frames[-1][1]["type"] != "idle":
                    return events
                while True:
                    s = await self.status(run_id, owner)
                    if s["last_seq"] > after or s["status"] in ("completed", "cancelled", "failed"):
                        break
                    await asyncio.sleep(frames[-1][1]["poll_after_ms"] / 1000)

    async def wait_for_event(self, run_id: str, kind: str) -> None:
        """Wait (max 5 s) until the run log holds an event of this kind."""
        async with asyncio.timeout(5):
            while not any(e.kind == kind for _, e in await self.stores.log.read(RunId(run_id), 0)):  # noqa: ASYNC110
                await asyncio.sleep(0.01)

    async def settle(self) -> None:
        await asyncio.gather(*self.tasks, return_exceptions=True)


@pytest.fixture
async def h(stores: Stores) -> AsyncIterator[Harness]:
    async with harness_for(stores, FAST) as harness:
        yield harness


@pytest.fixture
async def patient(stores: Stores) -> AsyncIterator[Harness]:
    """The h harness with a realistic queue limit: queued_at has whole-second resolution, so FAST's
    0.5 s limit judges any queued run stalled at once."""
    async with harness_for(stores, replace(FAST, max_queue_s=30)) as harness:
        yield harness


@contextlib.asynccontextmanager
async def harness_for(stores: Stores, settings: Settings) -> AsyncIterator[Harness]:
    convs = iter(range(1000))

    async def new_conversation() -> ConversationId:
        return ConversationId(f"conv_{next(convs)}")

    harness = Harness(stores, ScriptedModel(), settings)

    async def handle_job(p: Mapping[str, Any]) -> Mapping[str, Any]:
        return {"status": (await harness.worker.run(WorkerJob.from_payload(p))).value}

    app = create_app(
        stores=stores,
        settings=settings,
        invoke=harness.invoke,
        new_conversation=new_conversation,
    )
    worker_app = create_worker_app(handle_job)
    async with (
        httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as client,
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=worker_app, raise_app_exceptions=False), base_url="http://w"
        ) as wclient,
    ):
        harness.client, harness.worker_client = client, wclient
        yield harness
        await harness.settle()


def text(events: list[dict[str, Any]]) -> str:
    return "".join(e.get("delta", "") for e in events if e["type"] == "text")


def slow(seconds: int) -> list[Any]:
    """A tool call that takes `seconds` (the tool's parameter is an int)."""
    return [function_call("slow_lookup", {"order_id": "A1", "seconds": seconds}, call_id="c1")]


async def test_run_streams_tool_events_and_answer_then_done(h: Harness) -> None:
    h.model.extend(
        [
            [function_call("lookup_order", {"order_id": "A1"}, call_id="c1")],
            [assistant_message("Order A1 shipped Monday.")],
        ]
    )
    r = await h.start("chat-1", "When did A1 ship?")
    assert r.status_code == 202
    events = await h.stream(r.json()["run_id"])
    assert [e["type"] for e in events if e["type"] != "text"] == ["tool_called", "tool_output", "done"]
    assert text(events) == "Order A1 shipped Monday."
    run = await h.stores.runs.get(OwnerId("alice"), RunId(r.json()["run_id"]))
    assert run.status is RunStatus.COMPLETED


async def test_refresh_resumes_from_the_last_seen_event(h: Harness) -> None:
    h.model.extend([[assistant_message("one two three")]])
    rid = (await h.start("chat-1", "q")).json()["run_id"]
    full = await h.stream(rid)
    assert len(full) >= 2 and full[-1] == {"type": "done"}
    assert await h.stream(rid, after=1) == full[1:]
    # reconnecting after the terminal event ends promptly instead of polling to the 14-minute cap
    async with asyncio.timeout(2):
        assert await h.stream(rid, after=len(full)) == []


async def test_owner_checks(h: Harness) -> None:
    h.model.extend([[assistant_message("hi")]])
    rid = (await h.start("chat-1", "q")).json()["run_id"]
    c = h.client
    assert (await c.get(f"/api/runs/{rid}/stream", headers={"x-owner": "mallory"})).status_code == 403
    assert (await c.post(f"/api/runs/{rid}/cancel", headers={"x-owner": "mallory"})).status_code == 403
    assert (
        await c.post(f"/api/runs/{rid}/input", json={"text": "x"}, headers={"x-owner": "mallory"})
    ).status_code == 403
    assert (await h.start("chat-1", "x", owner="mallory")).status_code == 403
    assert (await c.get(f"/api/runs/{rid}/stream")).status_code == 401
    assert (await c.get("/api/runs/nope/stream", headers={"x-owner": "alice"})).status_code == 404
    assert (await c.post("/api/chats/c/runs", json={}, headers={"x-owner": "alice"})).status_code == 422


async def test_one_run_per_chat_and_one_conversation_per_chat(h: Harness) -> None:
    h.model.extend([slow(1), [assistant_message("first")], [assistant_message("second")]])
    first = await h.start("chat-1", "q1")
    busy = await h.start("chat-1", "q2")
    assert (first.status_code, busy.status_code) == (202, 409)
    await h.stream(first.json()["run_id"])
    again = await h.start("chat-1", "q3")  # sent the moment `done` was seen: the chat is already free
    assert again.status_code == 202
    await h.stream(again.json()["run_id"])
    conv_ids = {c.conversation_id for c in h.model.calls}
    assert conv_ids == {"conv_0"}  # every model call in the chat used the one conversation


async def test_cancel_stops_the_run(h: Harness) -> None:
    h.model.extend([slow(1), [assistant_message("never sent")]])
    rid = (await h.start("chat-1", "q")).json()["run_id"]
    await h.wait_for_event(rid, "tool_called")
    assert (await h.client.post(f"/api/runs/{rid}/cancel", headers={"x-owner": "alice"})).status_code == 202
    events = await h.stream(rid)
    assert events[-1] == {"type": "cancelled"}
    assert "never sent" not in text(events)
    assert (await h.stores.runs.get(OwnerId("alice"), RunId(rid))).status is RunStatus.CANCELLED


async def test_steering_input_continues_the_run_with_the_new_message(h: Harness) -> None:
    h.model.extend([slow(1), [assistant_message("BANANA")]])
    rid = (await h.start("chat-1", "Write a long story.")).json()["run_id"]
    await h.wait_for_event(rid, "tool_called")
    r = await h.client.post(
        f"/api/runs/{rid}/input", json={"text": "Reply only BANANA."}, headers={"x-owner": "alice"}
    )
    assert r.status_code == 202
    events = await h.stream(rid)
    assert {"type": "continued", "why": "input", "hop": 1} in events
    assert events[-1] == {"type": "done"} and text(events) == "BANANA"
    assert "Reply only BANANA." in json.dumps(h.model.calls[-1].input, default=str)
    run = await h.stores.runs.get(OwnerId("alice"), RunId(rid))
    assert (run.hops, run.pending_input) == (1, ())


async def test_budget_continues_in_a_new_invocation(h: Harness) -> None:
    h.settings = replace(FAST, run_budget_s=0.1)
    h.model.extend([slow(1), [assistant_message("A1 shipped Monday.")]])
    rid = (await h.start("chat-1", "q")).json()["run_id"]
    events = await h.stream(rid)
    assert {"type": "continued", "why": "budget", "hop": 1} in events
    assert events[-1] == {"type": "done"} and text(events) == "A1 shipped Monday."
    assert len(h.tasks) == 2  # the continuation ran as its own worker invocation


async def test_run_that_never_leaves_the_queue_fails_as_not_started(h: Harness) -> None:
    h.drop_jobs = True
    rid = (await h.start("chat-1", "q")).json()["run_id"]
    events = await h.stream(rid)
    assert events[-1]["type"] == "error" and events[-1]["message"].startswith("not started: queued for")
    assert (await h.stores.runs.get(OwnerId("alice"), RunId(rid))).status is RunStatus.FAILED
    assert (await h.start("chat-1", "q2")).status_code == 202  # the failed run released the chat
    # the message finally reaches a worker: it finds the run failed and does nothing
    late = await h.worker.run(WorkerJob("start", RunId(rid), OwnerId("alice")))
    assert late is RunStatus.FAILED and await h.stores.log.read(RunId(rid), len(events)) == []


async def test_a_deep_queue_never_refuses_a_new_run(h: Harness) -> None:
    """No global shed: runs wait in SQS for a worker however many are queued."""
    h.drop_jobs = True  # nothing reaches a worker
    for i in range(3 * FAST.max_active_runs):
        assert (await h.start(f"chat-{i}", "q", owner=f"user-{i}")).status_code == 202


async def test_an_owner_at_the_active_run_cap_gets_429_and_nobody_else_does(patient: Harness) -> None:
    h = patient
    h.drop_jobs = True
    for i in range(FAST.max_active_runs):
        assert (await h.start(f"chat-{i}", "q")).status_code == 202
    r = await h.start("chat-x", "q")
    assert (r.status_code, r.headers["retry-after"]) == (429, "5")
    assert "active runs" in r.json()["error"]
    with pytest.raises(NotFound):  # refused before anything was written
        await h.stores.chats.get(OwnerId("alice"), ChatId("chat-x"))
    assert (await h.start("chat-b", "q", owner="bob")).status_code == 202


async def test_a_run_that_ends_frees_its_slot_at_once(patient: Harness) -> None:
    h = patient
    h.drop_jobs = True
    rids = [(await h.start(f"chat-{i}", "q")).json()["run_id"] for i in range(FAST.max_active_runs)]
    assert (await h.start("chat-x", "q")).status_code == 429
    assert (
        await h.client.post(f"/api/runs/{rids[0]}/cancel", headers={"x-owner": "alice"})
    ).status_code == 202
    assert (await h.start("chat-x", "q")).status_code == 202


async def test_a_stalled_run_does_not_hold_a_slot(h: Harness) -> None:
    """At the cap, the owner's runs are judged first: one that never started is reaped, not counted."""
    h.drop_jobs = True
    for i in range(FAST.max_active_runs):
        assert (await h.start(f"chat-{i}", "q")).status_code == 202
    await asyncio.sleep(FAST.max_queue_s + 0.2)  # none ever reached a worker
    assert (await h.start("chat-x", "q")).status_code == 202


async def test_a_quiet_stream_ends_idle_and_the_client_resumes_from_status(h: Harness) -> None:
    """A stream holds a Lambda only while events flow: after IDLE_CLOSE_S without events it ends
    with an `idle` frame (not in the log), and the run carries on without a viewer."""
    h.model.extend([slow(2), [assistant_message("after the long tool")]])
    rid = (await h.start("chat-1", "q")).json()["run_id"]
    frames = await h.stream_once(rid)
    assert frames[-1] == (None, {"type": "idle", "poll_after_ms": int(FAST.idle_poll_s * 1000)})
    assert [e["type"] for _, e in frames[:-1]] == ["tool_called"]
    assert (await h.status(rid))["status"] == "running"
    events = await h.stream(rid, after=frames[-2][0] or 0)  # the client contract: poll, reattach
    assert events[-1]["type"] == "done" and text(events) == "after the long tool"
    assert "idle" not in [e.kind for _, e in await h.stores.log.read(RunId(rid), 0)]


async def test_status_reports_progress_and_reaps_a_stalled_run(stores: Stores) -> None:
    # 1.5 s: queued_at is whole seconds, so a fresh run is under 1 s + epsilon old, never stalled.
    async with harness_for(stores, replace(FAST, max_queue_s=1.5)) as h:
        h.drop_jobs = True
        rid = (await h.start("chat-1", "q")).json()["run_id"]
        assert await h.status(rid) == {"run_id": rid, "status": "queued", "last_seq": 0}
        assert (await h.client.get(f"/api/runs/{rid}", headers={"x-owner": "bob"})).status_code == 403
        await asyncio.sleep(1.6)
        s = await h.status(rid)  # nobody streams: the status call ends it
        assert (s["status"], s["last_seq"]) == ("failed", 1)


async def test_duplicate_delivery_runs_the_agent_once(h: Harness) -> None:
    h.model.extend([slow(1), [assistant_message("done once")]])
    rid = (await h.start("chat-1", "q")).json()["run_id"]
    await h.wait_for_event(rid, "tool_called")
    again = await h.worker.run(WorkerJob("start", RunId(rid), OwnerId("alice")))  # SQS delivered twice
    assert again is RunStatus.RUNNING
    events = await h.stream(rid)
    assert events[-1] == {"type": "done"} and text(events) == "done once"


async def test_worker_killed_mid_run_is_reported_lost(h: Harness) -> None:
    h.kill_after_s = 0.1
    h.model.extend([slow(5)])
    rid = (await h.start("chat-1", "q")).json()["run_id"]
    events = await h.stream(rid)
    assert events[-1]["type"] == "error" and "worker lost" in events[-1]["message"]
    assert "tool_called" in [e["type"] for e in events]


def sqs_event(body: Any) -> dict[str, Any]:
    return {"Records": [{"messageId": "m1", "body": json.dumps(body) if not isinstance(body, str) else body}]}


async def test_worker_entry_parses_the_sqs_event(h: Harness) -> None:
    h.model.extend([[assistant_message("hi")]])
    h.drop_jobs = True
    rid = (await h.start("chat-1", "q")).json()["run_id"]
    job = sqs_event({"kind": "start", "run_id": rid, "owner": "alice"})
    assert (await h.client.post("/events", json=job)).status_code == 404  # not on the API
    r = await h.worker_client.post("/events", json=job)
    assert r.json() == {"status": "completed"}
    for bad in (
        sqs_event({"kind": "bogus", "run_id": rid, "owner": "alice"}),
        sqs_event("not json"),
        {"kind": "start", "run_id": rid, "owner": "alice"},  # a bare payload is not an SQS event
    ):
        assert (await h.worker_client.post("/events", json=bad)).status_code == 400


async def test_answering_the_agents_question_continues_the_chat(h: Harness) -> None:
    h.model.extend([[assistant_message("Which order number?")], [assistant_message("A1 shipped Monday.")]])
    rid = (await h.start("chat-1", "where is my order?")).json()["run_id"]
    assert text(await h.stream(rid)) == "Which order number?"
    await h.settle()
    r = await h.client.post(f"/api/runs/{rid}/input", json={"text": "A1"}, headers={"x-owner": "alice"})
    body = r.json()
    assert r.status_code == 202 and body["input"] == "new_run" and body["chat_id"] == "chat-1"
    assert body["run_id"] != rid
    events = await h.stream(body["run_id"])
    assert events[-1] == {"type": "done"} and text(events) == "A1 shipped Monday."
    calls = h.model.calls  # the answer ran on the chat's conversation, so the first turn is context
    assert calls[-1].conversation_id == calls[0].conversation_id is not None
    assert (await h.client.post(f"/api/runs/{rid}/input", json={"text": "x"})).status_code == 401


async def test_error_before_take_fails_the_worker_invocation(h: Harness, monkeypatch: Any) -> None:
    """A 5xx makes the Web Adapter fail the invocation, so SQS redelivers instead of deleting."""
    h.drop_jobs = True
    rid = (await h.start("chat-1", "q")).json()["run_id"]

    async def flaky(*_: Any, **__: Any) -> None:
        raise ConnectionError("DynamoDB unavailable")

    monkeypatch.setattr(type(h.stores.runs), "take", flaky)
    job = sqs_event({"kind": "start", "run_id": rid, "owner": "alice"})
    assert (await h.worker_client.post("/events", json=job)).status_code == 500


async def test_continuation_that_fails_before_the_agent_hands_its_input_on(
    h: Harness, monkeypatch: Any
) -> None:
    """record_hop moved the steer out of the run into the message; a failure must not drop it."""
    h.model.extend([slow(1), [assistant_message("BANANA")]])
    queue: list[WorkerJob] = []

    async def hold(job: WorkerJob) -> None:
        queue.append(job)

    h.drop_jobs = True  # the API's start message: delivered by hand below
    rid = (await h.start("chat-1", "Write a long story.")).json()["run_id"]
    h.invoke = hold  # type: ignore[method-assign]  # the worker's own messages wait in `queue`
    first = asyncio.create_task(h.worker.run(WorkerJob("start", RunId(rid), OwnerId("alice"))))
    await h.wait_for_event(rid, "tool_called")
    await h.client.post(
        f"/api/runs/{rid}/input", json={"text": "Reply only BANANA."}, headers={"x-owner": "alice"}
    )
    assert await first is RunStatus.RUNNING  # hop recorded; the steer now lives only in the message
    real_get = type(h.stores.chats).get
    calls = [0]

    async def get_once_fails(self: Any, *a: Any) -> Any:
        calls[0] += 1
        if calls[0] == 1:
            raise ConnectionError("DynamoDB unavailable")
        return await real_get(self, *a)

    monkeypatch.setattr(type(h.stores.chats), "get", get_once_fails)
    [cont] = queue
    assert await h.worker.run(cont) is RunStatus.FAILED
    [nxt] = queue[1:]  # the steer went to the next run on the chat
    assert await h.worker.run(nxt) is RunStatus.COMPLETED
    assert any("Reply only BANANA." in json.dumps(c.input, default=str) for c in h.model.calls)


async def test_events_reads_the_log_as_json_for_a_viewer_without_a_stream(h: Harness) -> None:
    """A viewer the stream function refuses (its reserved concurrency is full) reads the same log
    by polling: same seqs, same events, and status in the same answer."""
    h.model.extend([[assistant_message("polled answer")]])
    rid = (await h.start("chat-1", "q")).json()["run_id"]
    await h.wait_for_event(rid, "done")
    r = await h.client.get(f"/api/runs/{rid}/events?after=0", headers={"x-owner": "alice"})
    body = r.json()
    assert r.status_code == 200 and body["status"] == "completed"
    assert [e["seq"] for e in body["events"]] == list(range(1, len(body["events"]) + 1))
    assert text(body["events"]) == "polled answer" and body["events"][-1]["type"] == "done"
    later = await h.client.get(
        f"/api/runs/{rid}/events?after={body['events'][-2]['seq']}", headers={"x-owner": "alice"}
    )
    assert [e["type"] for e in later.json()["events"]] == ["done"]
    other = await h.client.get(f"/api/runs/{rid}/events", headers={"x-owner": "bob"})
    assert other.status_code == 403


async def test_a_new_turn_repairs_the_conversation_and_a_resumed_hop_does_not(h: Harness) -> None:
    """A dead worker can leave a function call with no output in the chat's conversation; every run that
    starts a turn on it closes such calls first. A hop that resumes a checkpoint carries its own state."""
    h.settings = replace(FAST, run_budget_s=0.1)
    h.model.extend(
        [slow(1), [assistant_message("A1 shipped Monday.")], [assistant_message("B7 ships tomorrow.")]]
    )
    rid = (await h.start("chat-1", "where is my order?")).json()["run_id"]
    events = await h.stream(rid)
    assert any(e["type"] == "continued" and e["why"] == "budget" for e in events)  # one resumed hop
    await h.settle()
    r = await h.client.post(f"/api/runs/{rid}/input", json={"text": "and B7?"}, headers={"x-owner": "alice"})
    await h.stream(r.json()["run_id"])
    conversation = h.model.calls[0].conversation_id
    assert h.repaired == [conversation, conversation]  # the start and the new turn, not the resumed hop
