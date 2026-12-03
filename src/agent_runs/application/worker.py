"""Worker: runs or continues one agent run, appending its events to the run log.

Rules come from application.policy; persistence from the context repositories; the agent from
adapters.agent.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any

from agents import Agent, Runner
from agents.result import RunResultStreaming

from agent_runs.adapters.agent import to_domain_event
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
from agent_runs.application.worker_job import InvalidJob, Invoker, WorkerJob
from agent_runs.config import Settings
from agent_runs.run_log.events import Cancelled, Event, Failed
from agent_runs.run_log.repository import LogClosed, RunLog
from agent_runs.runs.model import InvalidTransition, Run, RunStatus, StopReason
from agent_runs.shared.ids import RunId

logger = logging.getLogger(__name__)
__all__ = ["InvalidJob", "Invoker", "Worker", "WorkerJob"]


@dataclass(slots=True)
class Worker:
    stores: Stores
    agent: Agent[Any]
    settings: Settings
    invoke: Invoker
    clock: Callable[[], float] = time.monotonic
    # Closes function calls a dead worker left unanswered in the conversation (adapters.conversations).
    # None in tests whose model keeps no conversation.
    close_orphan_calls: Callable[[str], Awaitable[list[str]]] | None = None

    @property
    def lifecycle(self) -> Lifecycle:
        return Lifecycle(self.stores, self.settings, self.invoke)

    async def run(self, job: WorkerJob) -> RunStatus:
        life = self.lifecycle
        try:
            run = await self.stores.runs.take(job.owner, job.run_id, job.hop)
        except InvalidTransition:
            # A duplicate or late message (the run is past this hop or ended), or a run cancelled
            # while it waited: this message has nothing to run.
            current = await self.stores.runs.get(job.owner, job.run_id)
            if current.status is RunStatus.QUEUED and current.cancel_requested:
                with contextlib.suppress(InvalidTransition):
                    await life.finish(
                        current, Finish(RunStatus.CANCELLED, Cancelled()), only_from=RunStatus.QUEUED
                    )
                current = await self.stores.runs.get(job.owner, job.run_id)
            return current.status
        # From here every failure ends the run through finish(): a run that was taken must not stay
        # `running` for a redelivery that take() would refuse.
        lost = asyncio.Event()  # the run was ended elsewhere (reaped): stop the agent now
        beat = asyncio.create_task(self._heartbeat(run.run_id, lost))
        log = _LogWriter(self.stores.log, run.run_id, self.settings.flush_s, lost)
        agent_started = False
        try:
            chat = await self.stores.chats.get(job.owner, run.chat_id)
            fresh_turn = job.kind == "start" or bool(job.new_turn)  # a checkpoint resumes its own state
            if fresh_turn and self.close_orphan_calls:
                closed = await self.close_orphan_calls(str(chat.conversation_id))
                if closed:
                    logger.warning("run %s: closed interrupted tool calls %s", run.run_id, closed)
            result = await self._start(job, run, str(chat.conversation_id))
            agent_started = True
            stop = await self._drain(result, run, log, lost)
            await log.close()
            latest = await self.stores.runs.get(job.owner, job.run_id)
            if latest.status.is_terminal:  # the reader reaped it meanwhile
                return latest.status
            nxt = decide_next(
                stop=stop,
                cancel_requested=latest.cancel_requested,
                answered=result.final_output is not None,
                pending_input=latest.pending_input,
                hops=latest.hops,
                max_hops=self.settings.max_hops,
            )
            if isinstance(nxt, Finish):
                await life.finish(latest, nxt)  # input that arrives meanwhile goes to the next run
                return nxt.status
            await self._continue(latest, nxt, result)
            return RunStatus.RUNNING
        except Exception as ex:  # the viewer must see the failure
            logger.exception("run %s: worker failed", run.run_id)
            await log.close()
            # record_hop moved this hop's input out of the run into the message; if the agent never
            # started, nothing has read it, so it goes to the next run like any unread input.
            carry = () if agent_started else job.new_input + job.new_turn
            with contextlib.suppress(InvalidTransition):  # already ended elsewhere
                await life.finish(
                    run, Finish(RunStatus.FAILED, Failed(f"{type(ex).__name__}: {ex}"[:300])), carry=carry
                )
            return (await self.stores.runs.get(job.owner, job.run_id)).status
        finally:
            beat.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await beat

    async def _start(self, job: WorkerJob, run: Run, conversation_id: str) -> RunResultStreaming:
        ctx = {"run_id": run.run_id, "owner": run.owner}
        if job.kind == "start":
            return Runner.run_streamed(self.agent, run.question, conversation_id=conversation_id, context=ctx)
        if job.new_turn:
            return Runner.run_streamed(
                self.agent, "\n".join(job.new_turn), conversation_id=conversation_id, context=ctx
            )
        state = await self.stores.checkpoints.load(run.owner, run.run_id, self.agent, ctx)
        if job.new_input:
            state.add_input([{"role": "user", "content": t} for t in job.new_input])
        return Runner.run_streamed(self.agent, state, conversation_id=conversation_id)

    async def _drain(
        self, result: RunResultStreaming, run: Run, log: _LogWriter, lost: asyncio.Event
    ) -> StopReason | None:
        """Stream the agent into the run log. Cancel, input and budget are checked on a timer, not on
        incoming events, so a stop takes effect during a long tool call too. Checks go on after an
        input or budget stop, so a cancel that follows still ends the run at once."""
        started = self.clock()
        stop: StopReason | None = None

        async def control() -> None:
            nonlocal stop
            while stop is not StopReason.CANCEL:
                await asyncio.sleep(self.settings.control_s)
                if lost.is_set():
                    result.cancel(mode="immediate")
                    return
                current = await self.stores.runs.get(run.owner, run.run_id)
                now = decide_stop(
                    cancel_requested=current.cancel_requested,
                    has_pending_input=bool(current.pending_input),
                    elapsed_s=self.clock() - started,
                    budget_s=self.settings.run_budget_s,
                )
                if now is StopReason.CANCEL:
                    stop = now
                    result.cancel(mode="immediate")  # a user stop ends generation now
                elif stop is None and now is not None:
                    stop = now
                    result.cancel(mode="after_turn")  # finish the turn, then checkpoint

        controller = asyncio.create_task(control())
        try:
            async for e in result.stream_events():
                if (ev := to_domain_event(e)) is not None:
                    log.add(ev)
        finally:
            controller.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await controller
        return stop

    async def _continue(self, run: Run, nxt: ResumeCheckpoint | NewTurn, result: RunResultStreaming) -> None:
        if isinstance(nxt, ResumeCheckpoint):
            version = await self.stores.checkpoints.save(
                run.owner, run.run_id, result.to_state(), run.checkpoint_version
            )
            await self.stores.runs.record_hop(run, nxt.hop, len(nxt.new_input), version)
            job = WorkerJob("continue", run.run_id, run.owner, hop=nxt.hop, new_input=nxt.new_input)
        else:
            await self.stores.runs.record_hop(run, nxt.hop, len(nxt.texts), None)
            job = WorkerJob("continue", run.run_id, run.owner, hop=nxt.hop, new_turn=nxt.texts)
        await self.stores.log.append(run.run_id, [continued_event(nxt)])
        await self.lifecycle.enqueue_hop(job)

    async def _heartbeat(self, run_id: RunId, lost: asyncio.Event) -> None:
        """take() stamped the first beat. A failed write is retried on the next beat: the reader
        waits stale_s, several beats, before it calls a worker lost."""
        while True:
            await asyncio.sleep(self.settings.heartbeat_s)
            try:
                alive = await self.stores.runs.heartbeat(run_id)
            except Exception:
                logger.warning("run %s: heartbeat write failed, retrying", run_id, exc_info=True)
                continue
            if not alive:
                lost.set()
                return


class _LogWriter:
    """Buffers events and appends them to the run log every flush_s on a timer, so an event is
    visible within flush_s even when the agent then goes quiet (a long tool call). close() stops
    the timer by signal, never by cancelling a write in progress, and flushes what is left. A closed
    log (the run was ended elsewhere) drops the rest and sets `lost`."""

    def __init__(self, log: RunLog, run_id: RunId, flush_s: float, lost: asyncio.Event) -> None:
        self._log, self._run_id, self._flush_s, self._lost = log, run_id, flush_s, lost
        self._buffer: list[Event] = []
        self._closing = asyncio.Event()
        self._task = asyncio.create_task(self._loop())

    def add(self, event: Event) -> None:
        self._buffer.append(event)

    async def close(self) -> None:
        self._closing.set()
        await self._task

    async def _loop(self) -> None:
        while not self._closing.is_set():
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._closing.wait(), timeout=self._flush_s)
            batch, self._buffer = self._buffer, []
            try:
                await self._log.append(self._run_id, batch)
            except LogClosed:
                self._lost.set()
                return
