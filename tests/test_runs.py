from __future__ import annotations

import gzip
from typing import Any

import pytest
from agents import Agent, Runner, function_tool
from agents.testing import ScriptedModel, assistant_message, function_call

from agent_runs.application.stores import Stores
from agent_runs.runs.model import InvalidTransition, Run, RunStatus, StaleCheckpoint
from agent_runs.shared.errors import AlreadyExists, Conflict, Forbidden, NotFound
from agent_runs.shared.ids import ChatId, OwnerId, RunId

U1, U2 = OwnerId("u1"), OwnerId("u2")
R1, C1 = RunId("r1"), ChatId("c1")


async def test_create_is_separate_from_resume(stores: Stores) -> None:
    with pytest.raises(NotFound):
        await stores.runs.get(U1, RunId("typo"))
    await stores.runs.create(U1, R1, C1, "q")
    with pytest.raises(AlreadyExists):
        await stores.runs.create(U1, R1, C1, "q")
    run = await stores.runs.get(U1, R1)
    assert (run.status, run.question, run.hops, run.pending_input) == (RunStatus.QUEUED, "q", 0, ())


async def test_other_owner_is_refused_everywhere(stores: Stores) -> None:
    await stores.runs.create(U1, R1, C1, "q")
    for call in (
        lambda: stores.runs.get(U2, R1),
        lambda: stores.runs.request_cancel(U2, R1),
        lambda: stores.runs.queue_input(U2, R1, "x"),
        lambda: stores.runs.take(U2, R1, 0),
    ):
        with pytest.raises(Forbidden):
            await call()


async def test_status_machine_is_enforced_by_the_write(stores: Stores) -> None:
    runs = stores.runs
    await runs.create(U1, R1, C1, "q")
    with pytest.raises(InvalidTransition):
        await runs.end(U1, R1, RunStatus.COMPLETED)  # queued -> completed is not a step
    await runs.take(U1, R1, 0)
    with pytest.raises(InvalidTransition):
        await runs.take(U1, R1, 0)  # a duplicate delivery can't take it twice
    await runs.record_hop(await runs.get(U1, R1), 1, consumed_inputs=0, checkpoint_version=None)
    assert (await runs.get(U1, R1)).status is RunStatus.QUEUED  # a hop waits in the queue again
    with pytest.raises(InvalidTransition):
        await runs.take(U1, R1, 0)  # a late copy of the start message finds the run past its hop
    await runs.take(U1, R1, 1)
    await runs.end(U1, R1, RunStatus.COMPLETED)
    await runs.end(U1, R1, RunStatus.COMPLETED)  # a repeated finish converges
    with pytest.raises(InvalidTransition):
        await runs.take(U1, R1, 1)
    with pytest.raises(InvalidTransition):
        await runs.record_hop(await runs.get(U1, R1), 2, consumed_inputs=0, checkpoint_version=None)


async def test_a_cancelled_queued_run_is_never_taken(stores: Stores) -> None:
    await stores.runs.create(U1, R1, C1, "q")
    await stores.runs.request_cancel(U1, R1)
    with pytest.raises(InvalidTransition):
        await stores.runs.take(U1, R1, 0)
    with pytest.raises(InvalidTransition):  # a cancel ends only a queued run; this one is
        await stores.runs.end(U1, R1, RunStatus.CANCELLED, only_from=RunStatus.RUNNING)
    await stores.runs.end(U1, R1, RunStatus.CANCELLED, only_from=RunStatus.QUEUED)


async def test_cancel_drops_pending_input_and_refuses_more(stores: Stores) -> None:
    await stores.runs.create(U1, R1, C1, "q")
    await stores.runs.take(U1, R1, 0)
    await stores.runs.queue_input(U1, R1, "before")
    await stores.runs.request_cancel(U1, R1)
    with pytest.raises(Conflict):  # 409 while the run stops; nothing restarts on its own
        await stores.runs.queue_input(U1, R1, "after")
    assert (await stores.runs.get(U1, R1)).pending_input == ()


async def test_record_hop_keeps_input_queued_after_the_read(stores: Stores) -> None:
    await stores.runs.create(U1, R1, C1, "q")
    await stores.runs.take(U1, R1, 0)
    await stores.runs.queue_input(U1, R1, "first")
    run = await stores.runs.get(U1, R1)  # the worker read one input
    await stores.runs.queue_input(U1, R1, "second")  # more arrives before the hop is recorded
    await stores.runs.record_hop(run, 1, consumed_inputs=1, checkpoint_version=None)
    after = await stores.runs.get(U1, R1)
    assert (after.hops, after.pending_input) == (1, ("second",))


async def test_claim_stalled_has_one_winner_and_respects_progress(table: Any) -> None:
    clock = [1_000_000.0]
    runs = Stores.for_table(table, clock=lambda: clock[0]).runs
    await runs.create(U1, R1, C1, "q")
    await runs.take(U1, R1, 0)
    stale = await runs.get(U1, R1)
    assert await runs.claim_stalled(stale)
    assert not await runs.claim_stalled(stale)  # second reader loses
    r2 = RunId("r2")
    await runs.create(U1, r2, C1, "q")
    await runs.take(U1, r2, 0)
    judged = await runs.get(U1, r2)
    clock[0] += 60
    await runs.heartbeat(r2)  # the worker came back after the reader's judgement
    assert not await runs.claim_stalled(judged)
    r3 = RunId("r3")
    await runs.create(U1, r3, C1, "q")
    judged = await runs.get(U1, r3)
    await runs.take(U1, r3, 0)  # a worker took it after the judgement
    assert not await runs.claim_stalled(judged)


def _run(status: RunStatus, heartbeat_at: int | None, queued_at: int = 1000, hops: int = 0) -> Run:
    return Run(
        RunId("r"), OwnerId("u"), ChatId("c"), status, "q", hops, queued_at, heartbeat_at, False, (), 0
    )


def test_stalled_judges_each_wait_by_its_own_limit() -> None:
    def stalled(run: Run, now: float) -> str | None:
        return run.stalled(now=now, stale_s=45, max_queue_s=60, max_hop_wait_s=300)

    assert stalled(_run(RunStatus.RUNNING, 1000), 1046) == "worker lost: no heartbeat for 46 s"
    assert stalled(_run(RunStatus.RUNNING, 1000), 1045) is None
    assert stalled(_run(RunStatus.QUEUED, None), 1046) is None  # waiting for a worker is not a lost worker
    assert stalled(_run(RunStatus.QUEUED, None), 1061) == "not started: queued for 61 s"
    hop = _run(RunStatus.QUEUED, 990, hops=1)  # a continuation: the viewer already has part of the answer
    assert stalled(hop, 1200) is None
    assert stalled(hop, 1301) == "continuation not picked up: queued for 301 s"
    assert stalled(_run(RunStatus.COMPLETED, 1000), 9999) is None


def _paused(calls: list[str]) -> Agent[Any]:
    @function_tool(needs_approval=True)
    def refund(order_id: str) -> str:
        """Refund an order."""
        calls.append(order_id)
        return "refunded"

    model = ScriptedModel(
        [[function_call("refund", {"order_id": "A1"}, call_id="c1")], [assistant_message("done")]]
    )
    return Agent(name="a", model=model, tools=[refund])


async def test_checkpoint_resumes_without_storing_the_context(stores: Stores) -> None:
    calls: list[str] = []
    agent = _paused(calls)
    r = await Runner.run(agent, "refund A1", context={"user": "u1", "api_key": "sk-SECRET-123"})
    assert r.interruptions
    assert await stores.checkpoints.save(U1, R1, r.to_state(), 0) == 1
    item = stores.checkpoints.table.get_item(Key={"PK": "run#r1", "SK": "state"})["Item"]
    assert "sk-SECRET-123" not in gzip.decompress(bytes(item["body_gz"])).decode()
    with pytest.raises(Forbidden):
        await stores.checkpoints.load(U2, R1, agent, {})
    state = await stores.checkpoints.load(U1, R1, agent, {"user": "u1"})
    for it in state.get_interruptions():
        state.approve(it)
    assert (await Runner.run(agent, state)).final_output == "done"
    assert calls == ["A1"]
    with pytest.raises(StaleCheckpoint):  # a second worker still holding version 0
        await stores.checkpoints.save(U1, R1, r.to_state(), 0)


async def test_ending_a_run_returns_input_that_arrived_after_the_read(stores: Stores) -> None:
    await stores.runs.create(U1, R1, C1, "q")
    await stores.runs.take(U1, R1, 0)
    await stores.runs.queue_input(U1, R1, "late")  # lands after the worker's last read
    assert await stores.runs.end(U1, R1, RunStatus.COMPLETED) == ("late",)  # handed on, not dropped
    assert (await stores.runs.get(U1, R1)).pending_input == ()


async def test_heartbeat_reports_a_run_that_was_ended_elsewhere(stores: Stores) -> None:
    await stores.runs.create(U1, R1, C1, "q")
    await stores.runs.take(U1, R1, 0)
    assert await stores.runs.heartbeat(R1)
    await stores.runs.end(U1, R1, RunStatus.FAILED)
    assert not await stores.runs.heartbeat(R1)


async def test_input_for_an_ended_run_is_refused_not_dropped(stores: Stores) -> None:
    await stores.runs.create(U1, R1, C1, "q")
    await stores.runs.take(U1, R1, 0)
    await stores.runs.end(U1, R1, RunStatus.COMPLETED)
    with pytest.raises(InvalidTransition):
        await stores.runs.queue_input(U1, R1, "too late")
    with pytest.raises(Forbidden):
        await stores.runs.queue_input(U2, R1, "x")


async def test_active_lists_an_owners_runs_until_they_end(stores: Stores) -> None:
    """The per-owner cap counts through a sparse index: create adds the run, the same write that
    ends it removes it, so a run can't stay counted after it ended, however it ended."""
    r2, r3 = RunId("r2"), RunId("r3")
    await stores.runs.create(U1, R1, C1, "q")
    await stores.runs.create(U1, r2, ChatId("c2"), "q")
    await stores.runs.create(U2, r3, ChatId("c3"), "q")
    assert sorted(await stores.runs.active(U1)) == [R1, r2]
    await stores.runs.take(U1, R1, 0)
    assert sorted(await stores.runs.active(U1)) == [R1, r2]  # running still counts
    await stores.runs.end(U1, R1, RunStatus.COMPLETED)
    await stores.runs.end(U1, r2, RunStatus.CANCELLED, only_from=RunStatus.QUEUED)
    assert await stores.runs.active(U1) == []
    assert await stores.runs.active(U2) == [r3]


async def test_log_reports_its_last_sequence_number(stores: Stores) -> None:
    from agent_runs.run_log.events import TextDelta

    assert await stores.log.last_seq(R1) == 0
    await stores.log.append(R1, [TextDelta("a"), TextDelta("b")])
    assert await stores.log.last_seq(R1) == 2
