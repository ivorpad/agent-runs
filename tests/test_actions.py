from __future__ import annotations

from typing import Any

import pytest

from agent_runs.actions.ledger import ActionInProgress, ActionLedger, ActionUncertain, SideEffectRejected
from agent_runs.shared.errors import Forbidden
from agent_runs.shared.ids import OwnerId, RunId

U1, U2, R1 = OwnerId("u1"), OwnerId("u2"), RunId("r1")


async def test_runs_a_side_effect_once_and_replays_its_result(table: Any) -> None:
    ledger, calls = ActionLedger(table), []

    async def provider(key: str) -> str:
        calls.append(key)
        return f"refund #{len(calls)}"

    args = {"order_id": "A1"}
    assert await ledger.once(U1, R1, "refund", args, provider) == "refund #1"
    assert await ledger.once(U1, R1, "refund", args, provider) == "refund #1"  # resume after a crash
    assert len(calls) == 1
    with pytest.raises(Forbidden):
        await ledger.once(U2, R1, "refund", args, provider)


async def test_never_retries_an_uncertain_side_effect_blindly(table: Any) -> None:
    now = [1_000_000.0]
    ledger = ActionLedger(table, clock=lambda: now[0])

    async def dies(key: str) -> str:
        raise RuntimeError("Lambda killed mid-call")

    async def provider(key: str) -> str:
        return "ok"

    async def declined(key: str) -> str:
        raise SideEffectRejected("card declined")

    with pytest.raises(RuntimeError):
        await ledger.once(U1, R1, "refund", {"order_id": "B2"}, dies, lease_s=60)
    with pytest.raises(ActionInProgress):
        await ledger.once(U1, R1, "refund", {"order_id": "B2"}, provider, lease_s=60)
    now[0] += 61
    with pytest.raises(ActionUncertain):
        await ledger.once(U1, R1, "refund", {"order_id": "B2"}, provider, lease_s=60)
    with pytest.raises(SideEffectRejected):
        await ledger.once(U1, R1, "refund", {"order_id": "C3"}, declined)
    assert await ledger.once(U1, R1, "refund", {"order_id": "C3"}, provider) == "ok"  # rejection cleared it
