"""The worker's queue message: one per worker invocation, parsed at the queue boundary."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from typing import Any, Literal

from agent_runs.shared.ids import OwnerId, RunId


@dataclass(frozen=True, slots=True)
class WorkerJob:
    """The queue message. `start` runs the question; `continue` resumes the checkpoint
    (adding new_input) or, when new_turn is set, starts a new turn on the same conversation."""

    kind: Literal["start", "continue"]
    run_id: RunId
    owner: OwnerId
    hop: int = 0  # the hop this message is for; a worker takes the run only at this hop
    new_input: tuple[str, ...] = ()
    new_turn: tuple[str, ...] = ()
    crash_after_s: int | None = None  # test hook, honoured only when Settings.test_hooks

    def to_payload(self) -> dict[str, Any]:
        return {
            "kind": self.kind,
            "run_id": self.run_id,
            "owner": self.owner,
            "hop": self.hop,
            "new_input": list(self.new_input),
            "new_turn": list(self.new_turn),
            "crash_after_s": self.crash_after_s,
        }

    @classmethod
    def from_payload(cls, p: Mapping[str, Any]) -> WorkerJob:
        """Parse a queue message (a system boundary): InvalidJob for anything malformed."""
        kind = p.get("kind")
        if kind not in ("start", "continue"):
            raise InvalidJob(f"unknown job kind {kind!r}")
        try:
            crash = p.get("crash_after_s")
            return cls(
                kind=kind,
                run_id=RunId(str(p["run_id"])),
                owner=OwnerId(str(p["owner"])),
                hop=int(p.get("hop", 0)),
                new_input=tuple(map(str, p.get("new_input") or ())),
                new_turn=tuple(map(str, p.get("new_turn") or ())),
                crash_after_s=int(crash) if crash is not None else None,
            )
        except (KeyError, TypeError, ValueError) as e:
            raise InvalidJob(f"malformed job payload: {e}") from e


class InvalidJob(ValueError):
    """The queue message is not a WorkerJob."""


Invoker = Callable[[WorkerJob], Awaitable[None]]  # fire-and-forget: SQS SendMessage in production
