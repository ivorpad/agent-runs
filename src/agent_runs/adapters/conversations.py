"""Repair a chat's OpenAI conversation before a new run uses it.

A worker that dies between the model's function call and the tool's output (a crash, a Lambda timeout
or OOM) leaves the call in the conversation with no output, and OpenAI then refuses every later turn
on it ("No tool output found for function call"). Before a run starts a new turn, each such call gets
an output saying the tool was interrupted, so the model sees what happened and the chat goes on.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Iterable, Mapping
from typing import Any

from openai import AsyncOpenAI, BadRequestError

from agent_runs.adapters.agent import BUSY

INTERRUPTED = "Tool interrupted: the worker stopped before this call returned. Its result is unknown."
BUSY_DELAY_S = 3.0
SCAN = 100  # recent items checked: an orphan is always among the last items a dead run wrote


def orphan_calls(items: Iterable[Mapping[str, Any]]) -> list[str]:
    """call_ids of function calls with no function_call_output, in conversation order."""
    calls, answered = [], set()
    for item in items:
        if item.get("type") == "function_call":
            calls.append(item["call_id"])
        elif item.get("type") == "function_call_output":
            answered.add(item["call_id"])
    return [c for c in calls if c not in answered]


async def _retry_busy[T](call: Callable[[], Awaitable[T]], tries: int = 6) -> T:
    """A dead run's response can hold the conversation for a few seconds (HTTP 400, nothing done)."""
    for attempt in range(tries):
        try:
            return await call()
        except BadRequestError as e:
            if BUSY not in str(e) or attempt == tries - 1:
                raise
            await asyncio.sleep(BUSY_DELAY_S)
    raise AssertionError("unreachable")


def closer(client: AsyncOpenAI) -> Callable[[str], Awaitable[list[str]]]:
    async def close_orphan_calls(conversation_id: str) -> list[str]:
        page = await _retry_busy(
            lambda: client.conversations.items.list(conversation_id, order="desc", limit=SCAN)
        )
        items = [i.model_dump() for i in reversed(page.data)]
        orphans = orphan_calls(items)
        if orphans:
            await _retry_busy(
                lambda: client.conversations.items.create(
                    conversation_id,
                    items=[
                        {"type": "function_call_output", "call_id": c, "output": INTERRUPTED} for c in orphans
                    ],
                )
            )
        return orphans

    return close_orphan_calls
