# ruff: noqa: F811  (the h fixture is imported from test_service and requested by name)
"""The service's run guarantees, each tested against the failure that would break it: no accepted
input is lost, no agent runs twice, a cancel ends the run at once, and every run ends within a
bounded time with nobody watching. *_control tests show the same scenario without the failure."""

from __future__ import annotations

import asyncio
import contextlib
import json
import time
from collections.abc import AsyncIterator
from dataclasses import replace
from typing import Any

import httpx
from agents.testing import ScriptedModel, assistant_message, function_call
from botocore.exceptions import ClientError
from test_service import FAST, Harness, h, slow, sqs_event, text  # noqa: F401

from agent_runs.adapters.http import create_app
from agent_runs.application.stores import Stores
from agent_runs.application.worker import WorkerJob
from agent_runs.config import Settings
from agent_runs.runs.model import RunStatus
from agent_runs.runs.repository import RunRepository
from agent_runs.shared.ids import ConversationId, OwnerId, RunId

ALICE = {"x-owner": "alice"}
A = OwnerId("alice")
ALICE_ID = A


def show(observed: Any) -> str:
    return "OBSERVED " + json.dumps(observed, default=str)


def sent(model: ScriptedModel) -> list[str]:
    """What each model call was given, as text."""
    return [json.dumps(c.input, default=str) for c in model.calls]


async def kinds(h: Harness, rid: str) -> list[str]:
    return [e.kind for _, e in await h.stores.log.read(RunId(rid), 0)]


@contextlib.asynccontextmanager
async def custom(stores: Stores, settings: Settings, *, fail_enqueue: int = 0) -> AsyncIterator[Harness]:
    """The h fixture, with the app built on the given settings/stores and an enqueue that can fail."""
    harness = Harness(stores, ScriptedModel(), settings)
    failures = [fail_enqueue]

    async def enqueue(job: WorkerJob) -> None:
        if failures[0] > 0:
            failures[0] -= 1
            raise ConnectionError("SQS SendMessage failed")
        await harness.invoke(job)

    async def new_conversation() -> ConversationId:
        return ConversationId("conv_0")

    async def queue_depth() -> int:
        return harness.queued

    app = create_app(
        stores=stores,
        settings=settings,
        invoke=enqueue,
        queue_depth=queue_depth,
        new_conversation=new_conversation,
    )
    transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
    async with httpx.AsyncClient(transport=transport, base_url="http://t") as client:
        harness.client = client
        yield harness
        await harness.settle()


# ---------- F1 (A3, A5): a second delivery of an older message takes a run queued between hops ----------


async def test_f1_duplicate_start_delivered_between_hops_reruns_the_question(h: Harness) -> None:
    h.model.extend([slow(1), [assistant_message("STORY AGAIN")], [assistant_message("BANANA")]])
    rid = (await h.start("chat-1", "Write a long story.")).json()["run_id"]
    h.drop_jobs = True  # the continuation message waits in the queue (workers busy)
    await h.wait_for_event(rid, "tool_called")
    r = await h.client.post(f"/api/runs/{rid}/input", json={"text": "Reply only BANANA."}, headers=ALICE)
    assert r.json()["input"] == "queued"
    await h.wait_for_event(rid, "continued")
    await h.settle()
    run = await h.stores.runs.get(A, RunId(rid))
    assert (run.status, run.hops) == (RunStatus.QUEUED, 1)
    calls_before = len(h.model.calls)

    dup = await h.worker.run(WorkerJob("start", RunId(rid), A))  # SQS delivers the start message again
    calls_by_dup = len(h.model.calls) - calls_before
    real = await h.worker.run(WorkerJob("continue", RunId(rid), A, hop=1, new_input=("Reply only BANANA.",)))

    inputs = sent(h.model)
    events = await h.stream(rid)
    observed = {
        "duplicate_returned": dup.value,
        "real_continuation_returned": real.value,
        "model_calls_made_by_duplicate": calls_by_dup,
        "calls_whose_whole_input_is_the_original_question": sum(
            1 for i in inputs if i == json.dumps([{"content": "Write a long story.", "role": "user"}])
        ),
        "steering_text_reached_model": any("Reply only BANANA." in i for i in inputs),
        "answer": text(events),
        "last_event": events[-1],
    }
    assert observed["model_calls_made_by_duplicate"] == 0 and observed["steering_text_reached_model"], show(
        observed
    )


async def test_f1_control_without_the_duplicate_the_steer_is_answered(h: Harness) -> None:
    h.model.extend([slow(1), [assistant_message("BANANA")]])
    rid = (await h.start("chat-1", "Write a long story.")).json()["run_id"]
    h.drop_jobs = True
    await h.wait_for_event(rid, "tool_called")
    await h.client.post(f"/api/runs/{rid}/input", json={"text": "Reply only BANANA."}, headers=ALICE)
    await h.wait_for_event(rid, "continued")
    await h.settle()
    real = await h.worker.run(WorkerJob("continue", RunId(rid), A, hop=1, new_input=("Reply only BANANA.",)))
    assert real is RunStatus.COMPLETED and text(await h.stream(rid)) == "BANANA"
    assert any("Reply only BANANA." in i for i in sent(h.model)) and len(h.model.calls) == 2


# ---------- F2 (A6): cancel after a steer, and cancel while queued ----------


async def test_f2_control_cancel_alone_is_fast(h: Harness) -> None:
    h.model.extend([slow(3), [assistant_message("never")]])
    rid = (await h.start("chat-1", "q")).json()["run_id"]
    await h.wait_for_event(rid, "tool_called")
    t0 = time.monotonic()
    await h.client.post(f"/api/runs/{rid}/cancel", headers=ALICE)
    events = await h.stream(rid)
    assert events[-1] == {"type": "cancelled"} and time.monotonic() - t0 < 0.5 and len(h.model.calls) == 1


async def test_f2_cancel_after_steer_is_ignored_until_the_turn_ends(h: Harness) -> None:
    h.model.extend([slow(3), [assistant_message("BANANA")]])
    rid = (await h.start("chat-1", "q")).json()["run_id"]
    await h.wait_for_event(rid, "tool_called")
    await h.client.post(f"/api/runs/{rid}/input", json={"text": "Reply only BANANA."}, headers=ALICE)
    await asyncio.sleep(0.2)  # ten control checks: the worker has seen the input
    calls_at_cancel, t0 = len(h.model.calls), time.monotonic()
    r = await h.client.post(f"/api/runs/{rid}/cancel", headers=ALICE)
    assert r.status_code == 202
    events = await h.stream(rid)
    observed: dict[str, Any] = {
        "seconds_from_cancel_to_terminal_event": round(time.monotonic() - t0, 2),
        "control_s": FAST.control_s,
        "model_calls_after_cancel": len(h.model.calls) - calls_at_cancel,
        "event_types": [e["type"] for e in events if e["type"] != "text"],
        "text_after_cancel": text(events),
    }
    ok = observed["model_calls_after_cancel"] == 0 and observed["seconds_from_cancel_to_terminal_event"] < 0.5
    assert ok, show(observed)


async def test_f2_cancel_of_a_queued_run_still_calls_the_model(h: Harness) -> None:
    h.model.extend([[assistant_message("answer to a cancelled question")]])
    h.drop_jobs = True  # the run waits in the queue
    rid = (await h.start("chat-1", "q")).json()["run_id"]
    assert (await h.client.post(f"/api/runs/{rid}/cancel", headers=ALICE)).status_code == 202
    status = await h.worker.run(WorkerJob("start", RunId(rid), A))  # the message reaches a worker
    events = await h.stream(rid)
    observed = {
        "model_calls": len(h.model.calls),
        "status": status.value,
        "text": text(events),
        "last": events[-1],
    }
    assert observed["model_calls"] == 0 and events[-1] == {"type": "cancelled"}, show(observed)


# ---------- F3 (A5): input acknowledged with 202 "queued", then never read ----------


async def test_f3_input_accepted_by_a_run_whose_worker_died_is_dropped(h: Harness) -> None:
    h.kill_after_s = 0.1
    h.model.extend([slow(5), [assistant_message("A1 shipped Monday.")]])
    rid = (await h.start("chat-1", "where is my order?")).json()["run_id"]
    await h.wait_for_event(rid, "tool_called")
    await asyncio.sleep(0.3)  # the worker is dead; nothing has reported it yet
    r = await h.client.post(f"/api/runs/{rid}/input", json={"text": "It is order A1."}, headers=ALICE)
    events = await h.stream(rid)
    await h.settle()
    run = await h.stores.runs.get(A, RunId(rid))
    observed = {
        "input_reply": (r.status_code, r.json()),
        "last_event": events[-1],
        "run_status": run.status.value,
        "pending_input_left_on_failed_run": run.pending_input,
        "input_reached_model": any("It is order A1." in i for i in sent(h.model)),
        "chat_active_run": (await h.stores.chats.get(A, run.chat_id)).active_run_id,
    }
    assert r.status_code != 202 or observed["input_reached_model"], show(observed)


async def test_f3_sixth_steer_fails_the_run_and_is_dropped(h: Harness) -> None:
    tool = {"order_id": "A1", "seconds": 1}
    h.model.extend([[function_call("slow_lookup", tool, call_id=f"c{i}")] for i in range(6)])
    h.model.extend([[assistant_message("final")]])
    rid = (await h.start("chat-1", "q")).json()["run_id"]
    replies = []
    for n in range(1, 7):
        async with asyncio.timeout(10):
            while (await kinds(h, rid)).count("tool_called") < n:  # noqa: ASYNC110
                await asyncio.sleep(0.01)
        r = await h.client.post(f"/api/runs/{rid}/input", json={"text": f"steer {n}"}, headers=ALICE)
        replies.append((r.status_code, r.json()["input"]))
    events = await h.stream(rid)
    await h.settle()  # input the run accepted but never read runs in the next run on the chat
    run = await h.stores.runs.get(A, RunId(rid))
    observed = {
        "replies": replies,
        "last_event": events[-1],
        "status": run.status.value,
        "pending_input_left": run.pending_input,
        "steer_6_reached_model": any("steer 6" in i for i in sent(h.model)),
    }
    assert observed["steer_6_reached_model"], show(observed)


# ---------- F4 (A4): only an open stream ends a stalled run; until then the chat is locked ----------


async def test_f4_failed_enqueue_locks_the_chat(stores: Stores) -> None:
    async with custom(stores, FAST, fail_enqueue=1) as hh:
        hh.model.extend([[assistant_message("hi")]])
        first = await hh.start("chat-1", "hello")
        retry = await hh.start("chat-1", "hello")
        observed = {
            "first": first.status_code,
            "first_body_has_run_id": "run_id" in first.text,
            "retry": (retry.status_code, retry.json()),
            "lease_s_with_default_settings": Settings(
                table="t", queue_url="q", openai_secret="s"
            ).chat_lease_s,
        }
        assert retry.status_code == 202, show(observed)


async def test_f4_dead_worker_with_no_viewer_blocks_the_chat_for_the_whole_lease(table: Any) -> None:
    now = [1_000_000.0]
    stores = Stores.for_table(table, clock=lambda: now[0])
    prod = Settings(table="t", queue_url="q", openai_secret="s")  # production defaults
    async with custom(stores, prod) as hh:
        hh.kill_after_s = 0.2
        hh.model.extend([slow(5)])
        rid = (await hh.start("chat-1", "q1")).json()["run_id"]
        await hh.wait_for_event(rid, "tool_called")
        await hh.settle()  # worker killed mid tool call; the viewer's tab is closed, nobody streams
        seen = {}
        for minutes in (2, 10, 49):
            now[0] = 1_000_000.0 + minutes * 60
            r = await hh.start("chat-1", "q2")
            run = await stores.runs.get(A, RunId(rid))
            silent = int(now[0] - (run.heartbeat_at or 0))
            seen[f"+{minutes}min"] = (r.status_code, run.status.value, f"heartbeat {silent}s old")
        observed = {"STALE_S": prod.stale_s, "chat_lease_s": prod.chat_lease_s, "new_message_on_chat": seen}
        assert seen["+2min"][0] == 202, show(observed)


# ---------- F5 (A1, A7): the worker entry is an ordinary route ----------


async def test_f5_any_client_can_run_its_queued_run_through_events(h: Harness) -> None:
    h.model.extend([[assistant_message("jumped the queue")]])
    h.drop_jobs = True  # every worker slot is busy: the message waits behind the concurrency cap
    rid = (await h.start("chat-1", "q")).json()["run_id"]
    h.queued = FAST.max_queued  # and the queue is at the shed limit
    r = await h.client.post(
        "/events", json=sqs_event({"kind": "start", "run_id": rid, "owner": "alice"})
    )  # no x-owner
    observed = {"status": r.status_code, "body": r.json(), "model_calls": len(h.model.calls)}
    assert r.status_code in (401, 403, 404) and len(h.model.calls) == 0, show(observed)


async def test_f5_events_takes_the_owner_from_the_body(h: Harness) -> None:
    h.model.extend([slow(1), [assistant_message("ok")]])
    rid = (await h.start("chat-1", "alice's question")).json()["run_id"]
    h.drop_jobs = True
    await h.wait_for_event(rid, "tool_called")
    await h.client.post(f"/api/runs/{rid}/input", json={"text": "alice steers"}, headers=ALICE)
    await h.wait_for_event(rid, "continued")
    await h.settle()  # alice's run is queued between hops
    body = {"kind": "continue", "run_id": rid, "owner": "alice", "new_turn": ["text from someone else"]}
    r = await h.client.post("/events", json=sqs_event(body), headers={"x-owner": "mallory"})
    observed = {
        "status": r.status_code,
        "body": r.json(),
        "injected_text_reached_model_on_alices_conversation": any(
            "text from someone else" in json.dumps(c.input, default=str) and c.conversation_id == "conv_0"
            for c in h.model.calls
        ),
    }
    assert r.status_code in (401, 403, 404), show(observed)


# ---------- F6 (A6), fault injection: one failed heartbeat write ----------


async def test_f6_one_failed_heartbeat_write_gets_a_live_worker_reported_lost(
    h: Harness, monkeypatch: Any
) -> None:
    real, n = RunRepository.heartbeat, [0]

    async def flaky(self: RunRepository, run_id: RunId) -> None:
        n[0] += 1
        if n[0] == 3:
            raise ConnectionError("one DynamoDB write failed")
        await real(self, run_id)

    monkeypatch.setattr(RunRepository, "heartbeat", flaky)
    h.settings = replace(FAST, stale_s=1.5, heartbeat_s=0.2)
    h.model.extend([slow(4), [assistant_message("late answer")], [assistant_message("second run")]])
    rid = (await h.start("chat-1", "q")).json()["run_id"]
    events = await h.stream(rid)  # ends on the reader's terminal event
    second = await h.start("chat-1", "q2")  # the chat was released while the first agent still runs
    results = await asyncio.gather(*h.tasks, return_exceptions=True)
    log = await kinds(h, rid)
    observed = {
        "stream_ended_with": events[-1],
        "worker_task_results": [repr(r) for r in results],
        "second_run_on_chat_while_first_agent_alive": second.status_code,
        "log_after_terminal_event": log[log.index("error") + 1 :] if "error" in log else [],
        "model_calls": len(h.model.calls),
    }
    assert events[-1] == {"type": "done"} and log[-1] == "done", show(observed)


# ---------- duplicates, cancel, hop limit, heartbeat ----------


def capture_jobs(h: Harness) -> list[WorkerJob]:
    """Jobs the worker sends to the queue are recorded instead of run (the queue holds them)."""
    jobs: list[WorkerJob] = []

    async def hold(job: WorkerJob) -> None:
        jobs.append(job)

    h.invoke = hold  # type: ignore[method-assign]  # the worker property reads self.invoke
    return jobs


def inputs(h: Harness) -> list[str]:
    return [json.dumps(c.input, default=str) for c in h.model.calls]


# A3/A5: a duplicate of an earlier message takes the run while it waits for its next hop.
async def test_adv_duplicate_start_while_queued_for_hop_reruns_question_and_drops_steer(h: Harness) -> None:
    h.drop_jobs = True  # the API's start message sits in the queue; we deliver it by hand
    h.model.extend([slow(1), [assistant_message("STALE RERUN")], [assistant_message("BANANA")]])
    rid = (await h.start("chat-1", "Write a long story.")).json()["run_id"]
    queue = capture_jobs(h)
    start_job = WorkerJob("start", RunId(rid), ALICE_ID)

    first = asyncio.create_task(h.worker.run(start_job))
    await h.wait_for_event(rid, "tool_called")
    r = await h.client.post(
        f"/api/runs/{rid}/input", json={"text": "Reply only BANANA."}, headers={"x-owner": "alice"}
    )
    assert r.json()["input"] == "queued"
    await first  # hop 1 recorded: run is QUEUED, continue job is in the queue
    run = await h.stores.runs.get(ALICE_ID, RunId(rid))
    print("after hop:", run.status, run.hops, run.pending_input, "queue:", queue)

    dup = await h.worker.run(start_job)  # SQS delivers the start message a second time
    cont = await h.worker.run(queue[0])  # the real continuation arrives
    print("duplicate start ->", dup, "| continue ->", cont)
    print("model calls:", len(h.model.calls), "| log:", await kinds(h, rid))
    print("model inputs:", inputs(h))
    print("text:", text(await h.stream(rid)))
    assert "Write a long story." not in inputs(h)[1], "the duplicate re-asked the original question"
    assert "Reply only BANANA." in inputs(h)[-1], "the steering input never reached the model"


# A5/A6: input accepted with 202 "queued" on a run whose cancel is pending, then never read.
async def test_adv_input_after_cancel_is_refused_then_starts_a_run_when_sent_again(h: Harness) -> None:
    h.settings = replace(FAST, control_s=0.3)
    h.model.extend([slow(1), [assistant_message("never")], [assistant_message("ANSWER TO FOLLOW-UP")]])
    rid = (await h.start("chat-1", "q")).json()["run_id"]
    await h.wait_for_event(rid, "tool_called")
    await h.client.post(f"/api/runs/{rid}/cancel", headers={"x-owner": "alice"})
    r = await h.client.post(
        f"/api/runs/{rid}/input", json={"text": "Actually, check B7"}, headers={"x-owner": "alice"}
    )
    print("input reply:", r.status_code, r.json())
    events = await h.stream(rid)
    await h.settle()
    run = await h.stores.runs.get(ALICE_ID, RunId(rid))
    print("final:", run.status, "pending_input:", run.pending_input, "last event:", events[-1])
    print("model saw follow-up:", any("check B7" in i for i in inputs(h)))
    # like a chat app's Stop: the message is refused while the run stops, never silently dropped, and
    # nothing starts on its own; once the run has ended the same message starts the next run
    assert r.status_code == 409 and not any("check B7" in i for i in inputs(h))
    again = await h.client.post(
        f"/api/runs/{rid}/input", json={"text": "Actually, check B7"}, headers={"x-owner": "alice"}
    )
    assert again.json()["input"] == "new_run"
    await h.stream(again.json()["run_id"])
    assert any("check B7" in i for i in inputs(h))


# A6: cancel requested while the run waits in the queue; the worker still runs the agent and its tools.
async def test_adv_cancel_while_queued_still_runs_agent_and_tool(h: Harness) -> None:
    h.drop_jobs = True
    h.settings = replace(FAST, control_s=1.0)  # the production default
    h.model.extend(
        [[function_call("lookup_order", {"order_id": "A1"}, call_id="c1")], [assistant_message("A1 shipped")]]
    )
    rid = (await h.start("chat-1", "q")).json()["run_id"]
    c = await h.client.post(f"/api/runs/{rid}/cancel", headers={"x-owner": "alice"})
    print("cancel reply:", c.status_code, c.json())
    status = await h.worker.run(WorkerJob("start", RunId(rid), ALICE_ID))
    print("worker ->", status, "| model calls:", len(h.model.calls), "| log:", await kinds(h, rid))
    assert status is RunStatus.CANCELLED and len(h.model.calls) == 0


# A5: a second steer when the run has used its last hop fails the run and is never read.
async def steer_twice(h: Harness, second: bool) -> tuple[Any, list[dict[str, Any]], Any]:
    h.settings = replace(FAST, max_hops=1)  # budget stays 60 s: no budget hops
    slow2 = [function_call("slow_lookup", {"order_id": "B7", "seconds": 1}, call_id="c2")]
    h.model.extend([slow(1), slow2, [assistant_message("A1 and B7 status")], [assistant_message("C3")]])
    rid = (await h.start("chat-1", "Where is A1?")).json()["run_id"]

    async def tool_calls(n: int) -> None:
        async with asyncio.timeout(5):
            while (await kinds(h, rid)).count("tool_called") < n:  # noqa: ASYNC110
                await asyncio.sleep(0.01)

    await tool_calls(1)
    await h.client.post(f"/api/runs/{rid}/input", json={"text": "And B7?"}, headers={"x-owner": "alice"})
    await tool_calls(2)  # hop 1 is running
    r = None
    if second:
        r = await h.client.post(
            f"/api/runs/{rid}/input", json={"text": "And C3?"}, headers={"x-owner": "alice"}
        )
    events = await h.stream(rid)
    await h.settle()  # input the run accepted but never read runs in the next run on the chat
    return r, events, await h.stores.runs.get(ALICE_ID, RunId(rid))


async def test_adv_control_one_steer_completes(h: Harness) -> None:
    _, events, run = await steer_twice(h, second=False)
    print("control:", run.status, events[-1])
    assert events[-1] == {"type": "done"}


async def test_adv_second_steer_in_last_hop_fails_run_and_is_dropped(h: Harness) -> None:
    r, events, run = await steer_twice(h, second=True)
    print("second input reply:", r.status_code, r.json())
    print("final:", run.status, "pending_input:", run.pending_input, "last event:", events[-1])
    print("model saw 'And C3?':", any("And C3?" in i for i in inputs(h)))
    assert any("And C3?" in i for i in inputs(h)), "accepted input never ran"


# A4/A6: one failed heartbeat write; the reader declares the live worker lost and frees the chat.
async def test_adv_heartbeat_error_reports_live_worker_lost(h: Harness, monkeypatch: Any) -> None:
    beats = 0
    real = RunRepository.heartbeat

    async def flaky(self: RunRepository, run_id: RunId) -> None:
        nonlocal beats
        beats += 1
        if beats == 2:  # one throttled write, after boto's own retries
            raise ClientError({"Error": {"Code": "ProvisionedThroughputExceededException"}}, "UpdateItem")
        await real(self, run_id)

    monkeypatch.setattr(RunRepository, "heartbeat", flaky)
    h.model.extend([slow(5), [assistant_message("second run")], [assistant_message("late answer")]])
    rid = (await h.start("chat-1", "q")).json()["run_id"]
    events = await h.stream(rid)
    print("viewer saw:", events[-1])
    worker1 = h.tasks[0]
    second = await h.start("chat-1", "another question")
    print("first worker still running:", not worker1.done(), "| second run on chat:", second.status_code)
    await h.settle()
    print("first run log:", await kinds(h, rid))
    print("first worker task raised:", repr(worker1.exception()))
    print("conversations used:", [c.conversation_id for c in h.model.calls])
    assert events[-1]["type"] == "done", "a live worker was reported lost"
