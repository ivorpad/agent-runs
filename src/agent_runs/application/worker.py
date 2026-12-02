"""Worker: runs or continues one agent run, appending its events to the run log.

Rules come from application.policy; persistence from the context repositories; the agent from
adapters.agent.
"""

from __future__ import annotations

import asyncio
import contextlib
import time
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from typing import Any, Literal

from agents import Agent, Runner
from agents.result import RunResultStreaming

from agent_runs.adapters.agent import to_domain_event
from agent_runs.application.lifecycle import finish
from agent_runs.application.policy import (
    Finish,
    NewTurn,
    ResumeCheckpoint,
    continued_event,
    decide_next,
    decide_stop,
)
from agent_runs.application.stores import Stores
from agent_runs.config import Settings
from agent_runs.run_log.events import Event, Failed
from agent_runs.run_log.repository import RunLog
from agent_runs.runs.model import Run, RunStatus, StopReason
from agent_runs.shared.ids import OwnerId, RunId


@dataclass(frozen=True, slots=True)
class WorkerJob:
    """The async-invoke payload. `start` runs the question; `continue` resumes the checkpoint
    (adding new_input) or, when new_turn is set, starts a new turn on the same conversation."""

    kind: Literal["start", "continue"]
    run_id: RunId
    owner: OwnerId
    new_input: tuple[str, ...] = ()
    new_turn: tuple[str, ...] = ()
    crash_after_s: int | None = None  # test hook, honoured only when Settings.test_hooks

    def to_payload(self) -> dict[str, Any]:
        return {
            "kind": self.kind,
            "run_id": self.run_id,
            "owner": self.owner,
            "new_input": list(self.new_input),
            "new_turn": list(self.new_turn),
            "crash_after_s": self.crash_after_s,
        }

    @classmethod
    def from_payload(cls, p: Mapping[str, Any]) -> WorkerJob:
        """Parse the async-invoke payload (a system boundary): InvalidJob for anything malformed."""
        kind = p.get("kind")
        if kind not in ("start", "continue"):
            raise InvalidJob(f"unknown job kind {kind!r}")
        try:
            crash = p.get("crash_after_s")
            return cls(
                kind=kind,
                run_id=RunId(str(p["run_id"])),
                owner=OwnerId(str(p["owner"])),
                new_input=tuple(map(str, p.get("new_input") or ())),
                new_turn=tuple(map(str, p.get("new_turn") or ())),
                crash_after_s=int(crash) if crash is not None else None,
            )
        except (KeyError, TypeError, ValueError) as e:
            raise InvalidJob(f"malformed job payload: {e}") from e


class InvalidJob(ValueError):
    """The async-invoke payload is not a WorkerJob."""


Invoker = Callable[[WorkerJob], Awaitable[None]]  # fire-and-forget: Lambda async invoke in production


@dataclass(slots=True)
class Worker:
    stores: Stores
    agent: Agent[Any]
    settings: Settings
    invoke: Invoker
    clock: Callable[[], float] = time.monotonic

    async def run(self, job: WorkerJob) -> RunStatus:
        run = await self.stores.runs.get(job.owner, job.run_id)
        chat = await self.stores.chats.get(job.owner, run.chat_id)
        await self.stores.runs.transition(job.owner, job.run_id, RunStatus.RUNNING)
        beat = asyncio.create_task(self._heartbeat(run.run_id))
        log = _LogWriter(self.stores.log, run.run_id, self.settings.flush_s)
        try:
            result = await self._start(job, run, str(chat.conversation_id))
            stop = await self._drain(result, run, log)
            await log.close()
            latest = await self.stores.runs.get(job.owner, job.run_id)
            nxt = decide_next(
                stop=stop,
                answered=result.final_output is not None,
                pending_input=latest.pending_input,
                hops=latest.hops,
                max_hops=self.settings.max_hops,
            )
            if isinstance(nxt, Finish):
                await finish(self.stores, latest, nxt)
                return nxt.status
            await self._continue(latest, nxt, result)
            return RunStatus.RUNNING
        except Exception as ex:  # the viewer must see the failure
            await log.close()
            await finish(
                self.stores, run, Finish(RunStatus.FAILED, Failed(f"{type(ex).__name__}: {ex}"[:300]))
            )
            return RunStatus.FAILED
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

    async def _drain(self, result: RunResultStreaming, run: Run, log: _LogWriter) -> StopReason | None:
        """Stream the agent into the run log. Cancel, input and budget are checked on a timer, not on
        incoming events, so a stop takes effect during a long tool call too."""
        started = self.clock()
        stop: StopReason | None = None

        async def control() -> None:
            nonlocal stop
            while stop is None:
                await asyncio.sleep(self.settings.control_s)
                current = await self.stores.runs.get(run.owner, run.run_id)
                stop = decide_stop(
                    cancel_requested=current.cancel_requested,
                    has_pending_input=bool(current.pending_input),
                    elapsed_s=self.clock() - started,
                    budget_s=self.settings.run_budget_s,
                )
                if stop is StopReason.CANCEL:
                    result.cancel(mode="immediate")  # a user stop ends generation now
                elif stop is not None:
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
            job = WorkerJob("continue", run.run_id, run.owner, new_input=nxt.new_input)
        else:
            await self.stores.runs.record_hop(run, nxt.hop, len(nxt.texts), None)
            job = WorkerJob("continue", run.run_id, run.owner, new_turn=nxt.texts)
        await self.stores.log.append(run.run_id, [continued_event(nxt)])
        await self.invoke(job)

    async def _heartbeat(self, run_id: RunId) -> None:
        while True:
            await self.stores.runs.heartbeat(run_id)
            await asyncio.sleep(self.settings.heartbeat_s)


class _LogWriter:
    """Buffers events and appends them to the run log every flush_s on a timer, so an event is
    visible within flush_s even when the agent then goes quiet (a long tool call). close() stops
    the timer by signal, never by cancelling a write in progress, and flushes what is left."""

    def __init__(self, log: RunLog, run_id: RunId, flush_s: float) -> None:
        self._log, self._run_id, self._flush_s = log, run_id, flush_s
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
            await self._log.append(self._run_id, batch)
