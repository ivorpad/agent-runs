"""A run's lifecycle across both Lambda roles: start, hand on, end, and reap when stalled.

Every way a run ends goes through finish(), which keeps three promises:
  - input the run accepted but never read is handed to a new run on the same chat, never dropped;
  - the chat is free (or already handed on) before the terminal event, so a client that sends its
    next message the moment it sees the event finds the chat free (verified race on AWS);
  - the terminal event closes the run log, so nothing can be appended after it.
"""

from __future__ import annotations

import contextlib
import dataclasses
import logging
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass

from agent_runs.application.policy import Finish
from agent_runs.application.stores import Stores
from agent_runs.application.worker_job import Invoker, WorkerJob
from agent_runs.chats.model import ChatBusy
from agent_runs.config import Settings
from agent_runs.run_log.events import Cancelled, Failed
from agent_runs.run_log.repository import LogClosed
from agent_runs.runs.model import InvalidTransition, Run, RunStatus
from agent_runs.shared.errors import AlreadyExists, NotFound, Overloaded
from agent_runs.shared.ids import ChatId, ConversationId, OwnerId, RunId

logger = logging.getLogger(__name__)


@dataclass(slots=True)
class Lifecycle:
    stores: Stores
    settings: Settings
    invoke: Invoker

    async def start(
        self,
        owner: OwnerId,
        chat: ChatId,
        q: str,
        *,
        new_conversation: Callable[[], Awaitable[ConversationId]],
        crash_after_s: int | None = None,
    ) -> RunId:
        """A new run from a user's message. 429 (Overloaded) when the owner already has
        max_active_runs live runs; there is no global limit, a busy service queues the run. A chat
        held by a stalled run is reaped first, so a dead worker never locks the chat until its lease
        ends."""
        await self._admit(owner)
        try:
            await self.stores.chats.get(owner, chat)  # Forbidden for another owner's chat
        except NotFound:  # first message: one OpenAI conversation per chat, created once
            with contextlib.suppress(AlreadyExists):  # a concurrent first message won the race
                await self.stores.chats.create(owner, chat, await new_conversation())
        run_id = RunId(uuid.uuid4().hex[:12])
        try:
            await self.stores.chats.claim(owner, chat, run_id, lease_s=self.settings.chat_lease_s)
        except ChatBusy:
            holder = (await self.stores.chats.get(owner, chat)).active_run_id
            if holder is None or not await self.reap(await self.stores.runs.get(owner, holder)):
                raise
            await self.stores.chats.claim(owner, chat, run_id, lease_s=self.settings.chat_lease_s)
        await self.stores.runs.create(owner, run_id, chat, q)
        await self._enqueue(WorkerJob("start", run_id, owner, crash_after_s=crash_after_s), owner, run_id)
        return run_id

    async def _admit(self, owner: OwnerId) -> None:
        """Refuse a start past the owner's cap. The index read is cheap; only at the cap are the
        runs judged one by one, so a run that ended or stalled (and is reaped here) frees its slot."""
        ids = await self.stores.runs.active(owner)
        if len(ids) < self.settings.max_active_runs:
            return
        live = 0
        for run_id in ids:
            with contextlib.suppress(NotFound):  # expired by TTL
                if not await self.reap(await self.stores.runs.get(owner, run_id)):
                    live += 1
        if live >= self.settings.max_active_runs:
            raise Overloaded(f"{live} active runs: send again once one has ended")

    async def enqueue_hop(self, job: WorkerJob) -> None:
        await self._enqueue(job, job.owner, job.run_id)

    async def finish(
        self,
        run: Run,
        outcome: Finish,
        *,
        only_from: RunStatus | None = None,
        carry: tuple[str, ...] = (),
    ) -> None:
        """End the run (see the module docstring). `carry` is accepted input that lives outside the
        run item (in a hop's message) and was never read; it is handed on with the pending input.
        Raises InvalidTransition when the run already ended some other way; a repeated finish of the
        same outcome converges."""
        unread = carry + await self.stores.runs.end(
            run.owner, run.run_id, outcome.status, only_from=only_from
        )
        next_run = await self._hand_on(run, unread) if unread else None
        if next_run is None:
            await self.stores.chats.release(run.chat_id, run.run_id)
        event = dataclasses.replace(outcome.event, next_run_id=next_run)
        with contextlib.suppress(LogClosed):  # already closed by an earlier finish of this run
            await self.stores.log.append(run.run_id, [event], close=True)

    async def cancel(self, owner: OwnerId, run_id: RunId) -> None:
        """A running run stops at its worker's next control check. A queued one ends here, so no
        worker ever starts it."""
        await self.stores.runs.request_cancel(owner, run_id)
        run = await self.stores.runs.get(owner, run_id)
        if run.status is RunStatus.QUEUED:
            with contextlib.suppress(InvalidTransition):  # a worker took it first and will stop it
                await self.finish(run, Finish(RunStatus.CANCELLED, Cancelled()), only_from=RunStatus.QUEUED)

    async def reap(self, run: Run, now: float | None = None) -> bool:
        """End a live run that can no longer finish on its own (Run.stalled). True when the run is
        now ended, by this call or an earlier one."""
        if run.status.is_terminal:
            return True
        reason = run.stalled(
            now=self.stores.runs.clock() if now is None else now,
            stale_s=self.settings.stale_s,
            max_queue_s=self.settings.max_queue_s,
            max_hop_wait_s=self.settings.max_hop_wait_s,
        )
        if reason is None or not await self.stores.runs.claim_stalled(run):
            return False
        await self.finish(run, Finish(RunStatus.FAILED, Failed(reason)))
        return True

    async def _hand_on(self, run: Run, unread: tuple[str, ...]) -> RunId | None:
        """Start the next run on the chat with input this run accepted but never read."""
        nxt = RunId(uuid.uuid4().hex[:12])
        try:
            await self.stores.chats.hand_over(run.chat_id, run.run_id, nxt, self.settings.chat_lease_s)
        except ChatBusy:  # the lease outlived its worst case and another run holds the chat
            logger.error("run %s: chat taken, %d unread input(s) not handed on", run.run_id, len(unread))
            return None
        await self.stores.runs.create(run.owner, nxt, run.chat_id, "\n".join(unread))
        await self._enqueue(WorkerJob("start", nxt, run.owner), run.owner, nxt)
        return nxt

    async def _enqueue(self, job: WorkerJob, owner: OwnerId, run_id: RunId) -> None:
        """A run whose message never reached the queue ends now and frees its chat."""
        try:
            await self.invoke(job)
        except Exception:
            with contextlib.suppress(InvalidTransition):
                run = await self.stores.runs.get(owner, run_id)
                await self.finish(run, Finish(RunStatus.FAILED, Failed("could not queue the run")))
            raise
