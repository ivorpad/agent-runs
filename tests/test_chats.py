from __future__ import annotations

from typing import Any

import pytest

from agent_runs.application.stores import Stores
from agent_runs.chats.model import ChatBusy
from agent_runs.shared.errors import Forbidden
from agent_runs.shared.ids import ChatId, ConversationId, OwnerId, RunId

U1, U2, C1 = OwnerId("u1"), OwnerId("u2"), ChatId("c1")


async def test_one_active_run_per_chat_with_an_expiring_lease(table: Any) -> None:
    now = [1_000_000.0]
    chats = Stores.for_table(table, clock=lambda: now[0]).chats
    await chats.create(U1, C1, ConversationId("conv_abc"))
    assert (await chats.claim(U1, C1, RunId("r1"), lease_s=60)).conversation_id == "conv_abc"
    await chats.claim(U1, C1, RunId("r1"), lease_s=60)  # same run: idempotent
    with pytest.raises(ChatBusy):
        await chats.claim(U1, C1, RunId("r2"), lease_s=60)
    with pytest.raises(Forbidden):
        await chats.claim(U2, C1, RunId("r2"), lease_s=60)
    await chats.release(C1, RunId("r2"))  # not the holder: no effect
    with pytest.raises(ChatBusy):
        await chats.claim(U1, C1, RunId("r2"), lease_s=60)
    now[0] += 61  # the holder's worker died
    await chats.claim(U1, C1, RunId("r3"), lease_s=60)
