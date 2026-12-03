from __future__ import annotations

from typing import Any

import pytest

from agent_runs.application.lifecycle import Lifecycle
from agent_runs.application.policy import (
    Finish,
    NewTurn,
    ResumeCheckpoint,
    continued_event,
    decide_next,
    decide_stop,
)
from agent_runs.application.stores import Stores
from agent_runs.application.worker_job import Invoker, WorkerJob
from agent_runs.config import Settings
from agent_runs.run_log.events import Cancelled, Continued, Done, Failed
from agent_runs.run_log.repository import LogClosed
from agent_runs.runs.model import RunStatus, StopReason
from agent_runs.shared.ids import ChatId, ConversationId, OwnerId, RunId

SETTINGS = Settings(table="t", queue_url="q", openai_secret="s")


def test_cancel_beats_input_beats_budget() -> None:
    stop = decide_stop
    assert stop(cancel_requested=True, has_pending_input=True, elapsed_s=999, budget_s=1) is StopReason.CANCEL
    assert stop(cancel_requested=False, has_pending_input=True, elapsed_s=999, budget_s=1) is StopReason.INPUT
    assert stop(cancel_requested=False, has_pending_input=False, elapsed_s=2, budget_s=1) is StopReason.BUDGET
    assert stop(cancel_requested=False, has_pending_input=False, elapsed_s=1, budget_s=1) is None


def test_next_step_after_the_stream_ends() -> None:
    def nxt(**kw: Any) -> Any:
        return decide_next(cancel_requested=False, **kw)

    assert nxt(stop=None, answered=True, pending_input=(), hops=0, max_hops=5) == Finish(
        RunStatus.COMPLETED, Done()
    )
    assert nxt(stop=StopReason.CANCEL, answered=False, pending_input=("x",), hops=0, max_hops=5) == Finish(
        RunStatus.CANCELLED, Cancelled()
    )
    assert nxt(
        stop=StopReason.BUDGET, answered=False, pending_input=(), hops=0, max_hops=5
    ) == ResumeCheckpoint(1, StopReason.BUDGET, ())
    # input that raced a budget stop is carried, not dropped (verified bug on AWS)
    assert nxt(
        stop=StopReason.BUDGET, answered=False, pending_input=("hi",), hops=0, max_hops=5
    ) == ResumeCheckpoint(1, StopReason.INPUT, ("hi",))
    # the turn already answered: no resume, it would write the answer again (verified bug on AWS)
    assert nxt(stop=StopReason.BUDGET, answered=True, pending_input=(), hops=0, max_hops=5) == Finish(
        RunStatus.COMPLETED, Done()
    )
    assert nxt(stop=StopReason.INPUT, answered=True, pending_input=("hi",), hops=2, max_hops=5) == NewTurn(
        3, ("hi",)
    )
    # input that arrived in the last control interval of a run that finished on its own is a new turn
    assert nxt(stop=None, answered=True, pending_input=("A1",), hops=0, max_hops=5) == NewTurn(1, ("A1",))
    assert nxt(stop=StopReason.BUDGET, answered=False, pending_input=(), hops=5, max_hops=5) == Finish(
        RunStatus.FAILED, Failed("run exceeded 5 continuations")
    )
    # out of hops with an answer and input waiting: the answer stands, the input goes to the next run
    assert nxt(stop=None, answered=True, pending_input=("x",), hops=5, max_hops=5) == Finish(
        RunStatus.COMPLETED, Done()
    )
    # a cancel that arrived after an input stop still wins
    assert decide_next(
        stop=StopReason.INPUT, cancel_requested=True, answered=False, pending_input=(), hops=0, max_hops=5
    ) == Finish(RunStatus.CANCELLED, Cancelled())


def test_continued_event_reports_input_when_input_drives_the_hop() -> None:
    assert continued_event(ResumeCheckpoint(1, StopReason.BUDGET, ())) == Continued(StopReason.BUDGET, 1)
    assert continued_event(ResumeCheckpoint(1, StopReason.INPUT, ("x",))) == Continued(StopReason.INPUT, 1)
    assert continued_event(NewTurn(2, ("x",))) == Continued(StopReason.INPUT, 2)


async def _running(stores: Stores) -> tuple[OwnerId, ChatId, RunId]:
    u, c, r = OwnerId("u1"), ChatId("c1"), RunId("r1")
    await stores.chats.create(u, c, ConversationId("conv"))
    await stores.chats.claim(u, c, r, lease_s=60)
    await stores.runs.create(u, r, c, "q")
    await stores.runs.take(u, r, 0)
    return u, c, r


async def test_finish_frees_the_chat_before_the_terminal_event(stores: Stores) -> None:
    u, c, r = await _running(stores)
    jobs: list[WorkerJob] = []
    life = Lifecycle(stores, SETTINGS, _collect(jobs))
    await life.finish(await stores.runs.get(u, r), Finish(RunStatus.COMPLETED, Done()))
    assert (await stores.runs.get(u, r)).status is RunStatus.COMPLETED
    assert (await stores.chats.get(u, c)).active_run_id is None
    assert await stores.log.read(r, 0) == [(1, Done())]
    assert jobs == []
    with pytest.raises(LogClosed):  # nothing may follow the terminal event
        await stores.log.append(r, [Done()])


async def test_finish_hands_unread_input_to_the_next_run(stores: Stores) -> None:
    u, c, r = await _running(stores)
    await stores.runs.queue_input(u, r, "and B7?")
    jobs: list[WorkerJob] = []
    life = Lifecycle(stores, SETTINGS, _collect(jobs))
    await life.finish(await stores.runs.get(u, r), Finish(RunStatus.FAILED, Failed("boom")))
    [(_, event)] = await stores.log.read(r, 0)
    assert isinstance(event, Failed) and event.next_run_id is not None
    nxt = RunId(event.next_run_id)
    assert (await stores.chats.get(u, c)).active_run_id == nxt  # handed over, never free in between
    assert (await stores.runs.get(u, nxt)).question == "and B7?"
    assert jobs == [WorkerJob("start", nxt, u)]


def _collect(jobs: list[WorkerJob]) -> Invoker:
    async def invoke(job: WorkerJob) -> None:
        jobs.append(job)

    return invoke
