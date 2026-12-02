from __future__ import annotations

import json

import pytest

from agent_runs.application.stores import Stores
from agent_runs.run_log.events import (
    Cancelled,
    Continued,
    Done,
    Event,
    Failed,
    TextDelta,
    ToolCalled,
    ToolOutput,
    from_wire,
    to_wire,
)
from agent_runs.run_log.polling import poll_delay
from agent_runs.runs.model import StopReason
from agent_runs.shared.ids import ChatId, OwnerId, RunId

MID = lambda: 0.5  # noqa: E731  jitter term = 0


@pytest.mark.parametrize(
    ("event", "wire"),
    [
        (TextDelta("hi"), {"type": "text", "delta": "hi"}),
        (ToolCalled('{"order_id":"A1"}'), {"type": "tool_called", "detail": '{"order_id":"A1"}'}),
        (ToolOutput("shipped"), {"type": "tool_output", "detail": "shipped"}),
        (Continued(StopReason.BUDGET, 1), {"type": "continued", "why": "budget", "hop": 1}),
        (Done(), {"type": "done"}),
        (Failed("boom"), {"type": "error", "message": "boom"}),
        (Cancelled(), {"type": "cancelled"}),
    ],
)
def test_wire_format_is_the_public_contract_and_round_trips(event: Event, wire: dict[str, object]) -> None:
    assert json.loads(to_wire(event)) == wire
    assert from_wire(json.dumps(wire)) == event


async def test_reads_only_events_after_the_cursor(stores: Stores) -> None:
    r1 = RunId("r1")
    await stores.runs.create(OwnerId("u1"), r1, ChatId("c1"), "q")
    await stores.log.append(r1, [TextDelta("a"), TextDelta("b")])
    await stores.log.append(r1, [TextDelta("c")])
    await stores.runs.queue_input(OwnerId("u1"), r1, "x")  # other items in the partition never read as events
    assert [s for s, _ in await stores.log.read(r1, 0)] == [1, 2, 3]
    assert await stores.log.read(r1, 2) == [(3, TextDelta("c"))]
    assert await stores.log.read(r1, 3) == []


def test_poll_delay_backs_off_to_the_cap_and_jitters() -> None:
    assert [poll_delay(n, min_s=0.25, max_s=2.0, rand=MID) for n in range(6)] == [
        0.25,
        0.5,
        1.0,
        2.0,
        2.0,
        2.0,
    ]
    assert poll_delay(0, min_s=0.25, max_s=2.0, rand=lambda: 0.0) == pytest.approx(0.2)
    assert poll_delay(9, min_s=0.25, max_s=2.0, rand=lambda: 1.0) == pytest.approx(2.4)
    assert poll_delay(10_000, min_s=0.25, max_s=2.0, rand=MID) == 2.0  # no overflow on long quiet stretches


def test_quiet_90s_costs_far_fewer_reads_than_fixed_polling() -> None:
    t, reads, streak = 0.0, 0, 0
    while t < 90:
        streak += 1
        reads += 1
        t += poll_delay(streak, min_s=0.25, max_s=2.0, rand=MID)
    assert reads <= 50  # fixed 250 ms: 360
