from __future__ import annotations

import gzip
from typing import Any

import pytest
from agents import Agent, Runner, function_tool
from agents.testing import ScriptedModel, assistant_message, function_call

from agent_runs.application.stores import Stores
from agent_runs.runs.model import InvalidTransition, Run, RunStatus, StaleCheckpoint
from agent_runs.shared.errors import AlreadyExists, Forbidden, NotFound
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
    assert (run.status, run.question, run.hops, run.pending_input) == (RunStatus.CREATED, "q", 0, ())


async def test_other_owner_is_refused_everywhere(stores: Stores) -> None:
    await stores.runs.create(U1, R1, C1, "q")
    for call in (
        lambda: stores.runs.get(U2, R1),
        lambda: stores.runs.request_cancel(U2, R1),
        lambda: stores.runs.queue_input(U2, R1, "x"),
        lambda: stores.runs.transition(U2, R1, RunStatus.RUNNING),
    ):
        with pytest.raises(Forbidden):
            await call()


async def test_status_machine_is_enforced_by_the_write(stores: Stores) -> None:
    runs = stores.runs
    await runs.create(U1, R1, C1, "q")
    with pytest.raises(InvalidTransition):
        await runs.transition(U1, R1, RunStatus.COMPLETED)  # created -> completed is not a step
    await runs.transition(U1, R1, RunStatus.RUNNING)
    await runs.transition(U1, R1, RunStatus.RUNNING)  # continuation hop
    await runs.transition(U1, R1, RunStatus.COMPLETED)
    await runs.transition(U1, R1, RunStatus.COMPLETED)  # a repeated finish converges
    with pytest.raises(InvalidTransition):
        await runs.transition(U1, R1, RunStatus.RUNNING)


async def test_record_hop_keeps_input_queued_after_the_read(stores: Stores) -> None:
    await stores.runs.create(U1, R1, C1, "q")
    await stores.runs.queue_input(U1, R1, "first")
    run = await stores.runs.get(U1, R1)  # the worker read one input
    await stores.runs.queue_input(U1, R1, "second")  # more arrives before the hop is recorded
    await stores.runs.record_hop(run, 1, consumed_inputs=1, checkpoint_version=None)
    after = await stores.runs.get(U1, R1)
    assert (after.hops, after.pending_input) == (1, ("second",))


async def test_claim_lost_has_one_winner_and_respects_a_fresh_heartbeat(table: Any) -> None:
    clock = [1_000_000.0]
    runs = Stores.for_table(table, clock=lambda: clock[0]).runs
    await runs.create(U1, R1, C1, "q")
    await runs.transition(U1, R1, RunStatus.RUNNING)
    await runs.heartbeat(R1)
    stale = await runs.get(U1, R1)
    assert await runs.claim_lost(stale)
    assert not await runs.claim_lost(stale)  # second reader loses
    r2 = RunId("r2")
    await runs.create(U1, r2, C1, "q")
    await runs.transition(U1, r2, RunStatus.RUNNING)
    await runs.heartbeat(r2)
    judged = await runs.get(U1, r2)
    clock[0] += 60
    await runs.heartbeat(r2)  # the worker came back after the reader's judgement
    assert not await runs.claim_lost(judged)


def _run(status: RunStatus, heartbeat_at: int | None, created_at: int = 1000) -> Run:
    return Run(RunId("r"), OwnerId("u"), ChatId("c"), status, "q", 0, created_at, heartbeat_at, False, (), 0)


def test_worker_lost_only_for_live_runs_past_the_stale_window() -> None:
    assert _run(RunStatus.RUNNING, 1000).worker_lost(now=1046, stale_s=45)
    assert not _run(RunStatus.RUNNING, 1000).worker_lost(now=1045, stale_s=45)
    assert _run(RunStatus.CREATED, None, created_at=1000).worker_lost(now=1046, stale_s=45)  # never started
    assert not _run(RunStatus.COMPLETED, 1000).worker_lost(now=9999, stale_s=45)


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
