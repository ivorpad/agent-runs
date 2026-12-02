"""The Run aggregate: who owns it, which chat it runs in, and where it is in its lifecycle."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum

from agent_runs.shared.errors import Conflict
from agent_runs.shared.ids import ChatId, OwnerId, RunId


class RunStatus(StrEnum):
    CREATED = "created"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"

    @property
    def is_terminal(self) -> bool:
        return self in {RunStatus.COMPLETED, RunStatus.FAILED, RunStatus.CANCELLED}


# new status -> statuses it may be entered from. RUNNING -> RUNNING is a continuation hop; a
# terminal status may be re-entered so a repeated finish converges instead of failing.
ALLOWED_FROM: Mapping[RunStatus, frozenset[RunStatus]] = {
    RunStatus.RUNNING: frozenset({RunStatus.CREATED, RunStatus.RUNNING}),
    RunStatus.COMPLETED: frozenset({RunStatus.RUNNING, RunStatus.COMPLETED}),
    RunStatus.CANCELLED: frozenset({RunStatus.RUNNING, RunStatus.CANCELLED}),
    RunStatus.FAILED: frozenset({RunStatus.CREATED, RunStatus.RUNNING, RunStatus.FAILED}),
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
    created_at: int
    heartbeat_at: int | None
    cancel_requested: bool
    pending_input: tuple[str, ...]
    checkpoint_version: int

    def worker_lost(self, *, now: float, stale_s: float) -> bool:
        """Live, but its heartbeat (or, before the first beat, its creation) is older than stale_s."""
        if self.status not in (RunStatus.CREATED, RunStatus.RUNNING):
            return False
        last_sign_of_life = self.heartbeat_at if self.heartbeat_at is not None else self.created_at
        return now - last_sign_of_life > stale_s
