"""OpenAI Agents SDK adapter: the agent, its tools, its retry policy, and SDK event -> domain Event."""

from __future__ import annotations

import asyncio
from typing import Any

from agents import Agent, ModelSettings, function_tool
from agents.models.interface import Model
from agents.retry import ModelRetrySettings, RetryDecision, RetryPolicyContext
from agents.stream_events import StreamEvent
from openai.types.responses import ResponseTextDeltaEvent

from agent_runs.run_log.events import Event, TextDelta, ToolCalled, ToolOutput

_BUSY = "Another process is currently operating on this conversation"


def _busy_policy(ctx: RetryPolicyContext) -> RetryDecision:
    """OpenAI rejects a request on a conversation another request is still using (HTTP 400, nothing
    processed), so that error alone is safe to retry. A timed-out request may already have added a
    turn to the conversation, so timeouts are not retried."""
    if _BUSY in (ctx.normalized.message or str(ctx.error)):
        return RetryDecision(retry=True, delay=3.0, reason="conversation busy")
    return RetryDecision(retry=False)


# Pair with AsyncOpenAI(max_retries=0) so this policy is the only retry layer.
CONVERSATION_RETRY = ModelRetrySettings(max_retries=5, policy=_busy_policy)

# Demo tools. Replace with real ones; wrap any tool that changes something outside the system in
# ActionLedger.once so a crash-and-resume cannot repeat it.
ORDERS = {"A1": "shipped Monday 2 Dec via DPD, tracking 15501234", "B7": "packed, ships tomorrow"}


@function_tool
def lookup_order(order_id: str) -> str:
    """Look up an order's shipping status."""
    return ORDERS.get(order_id.upper(), "no such order")


@function_tool
async def slow_lookup(order_id: str, seconds: int) -> str:
    """Look up an order in the slow warehouse system; takes `seconds` seconds."""
    await asyncio.sleep(min(seconds, 120))
    return ORDERS.get(order_id.upper(), "no such order")


def build_agent(model: str | Model = "gpt-6-luna") -> Agent[Any]:
    return Agent(
        name="support",
        model=model,
        tools=[lookup_order, slow_lookup],
        instructions="You are an order-support agent. Use the tools for order questions. Be brief.",
        model_settings=ModelSettings(truncation="auto", retry=CONVERSATION_RETRY),
    )


def to_domain_event(e: StreamEvent) -> Event | None:
    """The SDK events a viewer sees. Everything else (reasoning, item bookkeeping) is dropped."""
    if e.type == "raw_response_event" and isinstance(e.data, ResponseTextDeltaEvent):
        return TextDelta(e.data.delta)
    if e.type == "run_item_stream_event" and e.name == "tool_called":
        return ToolCalled(str(getattr(e.item.raw_item, "arguments", ""))[:120])
    if e.type == "run_item_stream_event" and e.name == "tool_output":
        return ToolOutput(str(getattr(e.item, "output", ""))[:120])
    return None
