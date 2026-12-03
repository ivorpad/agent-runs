"""What a viewer sees: the run's events and their wire format (the public SSE contract)."""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any, Literal

from agent_runs.runs.model import StopReason


@dataclass(frozen=True, slots=True)
class TextDelta:
    delta: str
    kind: Literal["text"] = "text"


@dataclass(frozen=True, slots=True)
class ToolCalled:
    detail: str
    kind: Literal["tool_called"] = "tool_called"


@dataclass(frozen=True, slots=True)
class ToolOutput:
    detail: str
    kind: Literal["tool_output"] = "tool_output"


@dataclass(frozen=True, slots=True)
class Continued:
    why: StopReason
    hop: int
    kind: Literal["continued"] = "continued"


# Terminal events. next_run_id is set when input the run had accepted but not read was handed to a
# new run on the same chat; the client streams that run next.


@dataclass(frozen=True, slots=True)
class Done:
    next_run_id: str | None = None
    kind: Literal["done"] = "done"


@dataclass(frozen=True, slots=True)
class Failed:
    message: str
    next_run_id: str | None = None
    kind: Literal["error"] = "error"


@dataclass(frozen=True, slots=True)
class Cancelled:
    next_run_id: str | None = None
    kind: Literal["cancelled"] = "cancelled"


Event = TextDelta | ToolCalled | ToolOutput | Continued | Done | Failed | Cancelled
TerminalEvent = Done | Failed | Cancelled

PING_FRAME = ": ping\n\n"


def is_terminal(event: Event) -> bool:
    return isinstance(event, Done | Failed | Cancelled)


def to_wire(event: Event) -> str:
    match event:
        case TextDelta(delta=d):
            body: dict[str, Any] = {"type": "text", "delta": d}
        case ToolCalled(detail=d) | ToolOutput(detail=d):
            body = {"type": event.kind, "detail": d}
        case Continued(why=w, hop=h):
            body = {"type": "continued", "why": w.value, "hop": h}
        case Failed(message=m):
            body = {"type": "error", "message": m}
        case Done() | Cancelled():
            body = {"type": event.kind}
    if isinstance(event, Done | Failed | Cancelled) and event.next_run_id:
        body["next_run_id"] = event.next_run_id
    return json.dumps(body)


def from_wire(raw: str) -> Event:
    """Parse a stored event. Only data this service wrote reaches here."""
    d = json.loads(raw)
    match d["type"]:
        case "text":
            return TextDelta(d["delta"])
        case "tool_called":
            return ToolCalled(d["detail"])
        case "tool_output":
            return ToolOutput(d["detail"])
        case "continued":
            return Continued(StopReason(d["why"]), int(d["hop"]))
        case "done":
            return Done(d.get("next_run_id"))
        case "error":
            return Failed(d["message"], d.get("next_run_id"))
        case "cancelled":
            return Cancelled(d.get("next_run_id"))
        case other:
            raise ValueError(f"unknown event type {other!r}")


def idle_frame(poll_s: float) -> str:
    """Ends a quiet stream. No `id:` line: it is not in the log, so the client's last id stays put."""
    return f"data: {json.dumps({'type': 'idle', 'poll_after_ms': int(poll_s * 1000)})}\n\n"


def sse_frame(seq: int, event: Event) -> str:
    return f"id: {seq}\ndata: {to_wire(event)}\n\n"
