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


@dataclass(frozen=True, slots=True)
class Done:
    kind: Literal["done"] = "done"


@dataclass(frozen=True, slots=True)
class Failed:
    message: str
    kind: Literal["error"] = "error"


@dataclass(frozen=True, slots=True)
class Cancelled:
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
            return Done()
        case "error":
            return Failed(d["message"])
        case "cancelled":
            return Cancelled()
        case other:
            raise ValueError(f"unknown event type {other!r}")


def sse_frame(seq: int, event: Event) -> str:
    return f"id: {seq}\ndata: {to_wire(event)}\n\n"
