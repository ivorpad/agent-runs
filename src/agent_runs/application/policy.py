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
    *,
    stop: StopReason | None,
    cancel_requested: bool,
    answered: bool,
    pending_input: tuple[str, ...],
    hops: int,
    max_hops: int,
) -> Next:
    """What to do once the agent's stream has ended. A Finish never drops input: whoever ends the
    run hands pending input to the next run on the chat (lifecycle.finish)."""
    if stop is StopReason.CANCEL or cancel_requested:  # a cancel that came after another stop still wins
        return Finish(RunStatus.CANCELLED, Cancelled())
    if not pending_input and (stop is None or answered):
        return Finish(RunStatus.COMPLETED, Done())  # resuming an answered turn would write it again
    hop = hops + 1
    if hop > max_hops:
        if answered:
            return Finish(RunStatus.COMPLETED, Done())
        return Finish(RunStatus.FAILED, Failed(f"run exceeded {max_hops} continuations"))
    if answered:
        return NewTurn(hop, pending_input)
    return ResumeCheckpoint(hop, StopReason.INPUT if pending_input or stop is None else stop, pending_input)


def continued_event(nxt: ResumeCheckpoint | NewTurn) -> Continued:
    why = StopReason.INPUT if isinstance(nxt, NewTurn) or nxt.new_input else nxt.why
    return Continued(why, nxt.hop)
