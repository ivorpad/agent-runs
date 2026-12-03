"""Closing function calls a dead worker left unanswered in a chat's OpenAI conversation."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Any

import httpx2 as httpx
from openai import BadRequestError

from agent_runs.adapters import conversations
from agent_runs.adapters.agent import BUSY
from agent_runs.adapters.conversations import INTERRUPTED, closer, orphan_calls


def test_finds_calls_without_output_in_order() -> None:
    items = [
        {"type": "message", "role": "user"},
        {"type": "function_call", "call_id": "a"},
        {"type": "function_call_output", "call_id": "a"},
        {"type": "function_call", "call_id": "b"},
        {"type": "function_call", "call_id": "c"},
    ]
    assert orphan_calls(items) == ["b", "c"]
    assert orphan_calls(items[:3]) == []


@dataclass
class _Item:
    data: dict[str, Any]

    def model_dump(self) -> dict[str, Any]:
        return self.data


@dataclass
class _Page:
    data: list[_Item]


@dataclass
class _Items:
    newest_first: list[dict[str, Any]]
    busy_once: bool = True
    created: list[Any] = field(default_factory=list)

    async def list(self, conversation_id: str, *, order: str, limit: int) -> _Page:
        assert order == "desc"
        if self.busy_once:
            self.busy_once = False
            req = httpx.Request("GET", "https://api.openai.com/v1/conversations/x/items")
            raise BadRequestError(BUSY, response=httpx.Response(400, request=req), body=None)
        return _Page([_Item(i) for i in self.newest_first[:limit]])

    async def create(self, conversation_id: str, *, items: Sequence[dict[str, Any]]) -> None:
        self.created.append((conversation_id, items))


@dataclass
class _Client:
    items: _Items

    @property
    def conversations(self) -> Any:
        return self


async def test_closes_orphans_after_a_busy_conversation_frees(monkeypatch: Any) -> None:
    monkeypatch.setattr(conversations, "BUSY_DELAY_S", 0)
    items = _Items([{"type": "function_call", "call_id": "c9"}, {"type": "message", "role": "user"}])
    close = closer(_Client(items))  # type: ignore[arg-type]
    assert await close("conv_1") == ["c9"]
    assert items.created == [
        ("conv_1", [{"type": "function_call_output", "call_id": "c9", "output": INTERRUPTED}])
    ]


async def test_writes_nothing_to_a_healthy_conversation() -> None:
    items = _Items(
        [{"type": "function_call_output", "call_id": "c1"}, {"type": "function_call", "call_id": "c1"}],
        busy_once=False,
    )
    assert await closer(_Client(items))("conv_1") == []  # type: ignore[arg-type]
    assert items.created == []
