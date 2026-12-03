"""The Run aggregate: who owns it, which chat it runs in, and where it is in its lifecycle."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum

from agent_runs.shared.errors import Conflict
from agent_runs.shared.ids import ChatId, OwnerId, RunId


class RunStatus(StrEnum):
    QUEUED = "queued"  # waiting in SQS for a worker: at creation and between continuation hops
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"

    @property
    def is_terminal(self) -> bool:
        return self in {RunStatus.COMPLETED, RunStatus.FAILED, RunStatus.CANCELLED}


# new status -> statuses it may be entered from. A continuation hop is RUNNING -> QUEUED -> RUNNING,
# and a worker takes a queued run only at the hop its message names, so a duplicate or late message
# finds nothing to take. A queued run can be cancelled before any worker takes it. A terminal status
# may be re-entered so a repeated finish converges instead of failing.
ALLOWED_FROM: Mapping[RunStatus, frozenset[RunStatus]] = {
    RunStatus.QUEUED: frozenset({RunStatus.RUNNING}),
    RunStatus.RUNNING: frozenset({RunStatus.QUEUED}),
    RunStatus.COMPLETED: frozenset({RunStatus.RUNNING, RunStatus.COMPLETED}),
    RunStatus.CANCELLED: frozenset({RunStatus.QUEUED, RunStatus.RUNNING, RunStatus.CANCELLED}),
    RunStatus.FAILED: frozenset({RunStatus.QUEUED, RunStatus.RUNNING, RunStatus.FAILED}),
}


class StopReason(StrEnum):
    """Why a worker stopped a run before the agent finished on its own."""

    CANCEL = "cancel"
    INPUT = "input"
    BUDGET = "budget"


class InvalidTransition(Conflict): ...


class StaleCheckpoint(Conflict): ...


@dataclass(frozen=True, slots=True)
class Run:
    run_id: RunId
    owner: OwnerId
    chat_id: ChatId
    status: RunStatus
    question: str
    hops: int
    queued_at: int  # when it last entered QUEUED
    heartbeat_at: int | None  # set when a worker takes it, then every heartbeat_s
    cancel_requested: bool
    pending_input: tuple[str, ...]
    checkpoint_version: int

    def stalled(self, *, now: float, stale_s: float, max_queue_s: float, max_hop_wait_s: float) -> str | None:
        """Why this live run can no longer finish on its own, or None. A queued run waits for a free
        worker: a new run up to max_queue_s, a continuation (the viewer already has part of the answer)
        up to max_hop_wait_s. A running one must keep beating (stale_s)."""
        if self.status is RunStatus.QUEUED:
            waited = now - self.queued_at
            if self.hops == 0 and waited > max_queue_s:
                return f"not started: queued for {int(waited)} s"
            if self.hops > 0 and waited > max_hop_wait_s:
                return f"continuation not picked up: queued for {int(waited)} s"
        if self.status is RunStatus.RUNNING:
            silent = now - (self.heartbeat_at if self.heartbeat_at is not None else self.queued_at)
            if silent > stale_s:
                return f"worker lost: no heartbeat for {int(silent)} s"
        return None
