"""How a worker drives a run: when to stop the agent, and what to do once its stream ends. Pure."""

from __future__ import annotations

from dataclasses import dataclass

from agent_runs.run_log.events import Cancelled, Continued, Done, Failed, TerminalEvent
from agent_runs.runs.model import RunStatus, StopReason


def decide_stop(
    *, cancel_requested: bool, has_pending_input: bool, elapsed_s: float, budget_s: float
) -> StopReason | None:
    """Checked on a timer while the agent runs. Cancel wins over input over budget."""
    if cancel_requested:
        return StopReason.CANCEL
    if has_pending_input:
        return StopReason.INPUT
    if elapsed_s > budget_s:
        return StopReason.BUDGET
    return None


@dataclass(frozen=True, slots=True)
class Finish:
    """End the run with this status and terminal event."""

    status: RunStatus
    event: TerminalEvent


@dataclass(frozen=True, slots=True)
class ResumeCheckpoint:
    """The turn was cut mid-way: checkpoint the run and continue it, adding any queued input."""

    hop: int
    why: StopReason
    new_input: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class NewTurn:
    """The turn already answered: queued input becomes a new turn on the same conversation."""

    hop: int
    texts: tuple[str, ...]


Next = Finish | ResumeCheckpoint | NewTurn


def decide_next(
    *, stop: StopReason | None, answered: bool, pending_input: tuple[str, ...], hops: int, max_hops: int
) -> Next:
    if stop is None:
        return Finish(RunStatus.COMPLETED, Done())
    if stop is StopReason.CANCEL:
        return Finish(RunStatus.CANCELLED, Cancelled())
    hop = hops + 1
    if hop > max_hops:
        return Finish(RunStatus.FAILED, Failed(f"run exceeded {max_hops} continuations"))
    if answered and not pending_input:  # budget hit after the answer: resuming would write it again
        return Finish(RunStatus.COMPLETED, Done())
    if answered:
        return NewTurn(hop, pending_input)
    return ResumeCheckpoint(hop, StopReason.INPUT if pending_input else stop, pending_input)


def continued_event(nxt: ResumeCheckpoint | NewTurn) -> Continued:
    why = StopReason.INPUT if isinstance(nxt, NewTurn) or nxt.new_input else nxt.why
    return Continued(why, nxt.hop)
