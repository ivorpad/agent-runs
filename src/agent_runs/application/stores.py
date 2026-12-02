"""The repositories the application layer works with, built over one table."""

from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from agent_runs.actions.ledger import ActionLedger
from agent_runs.chats.repository import ChatRepository
from agent_runs.run_log.repository import RunLog
from agent_runs.runs.checkpoints import CheckpointStore
from agent_runs.runs.repository import RunRepository


@dataclass(frozen=True, slots=True)
class Stores:
    runs: RunRepository
    chats: ChatRepository
    log: RunLog
    checkpoints: CheckpointStore
    actions: ActionLedger

    @classmethod
    def for_table(
        cls, table: Any, *, ttl_s: int = 7 * 86400, clock: Callable[[], float] = time.time
    ) -> Stores:
        return cls(
            runs=RunRepository(table, ttl_s, clock),
            chats=ChatRepository(table, clock),
            log=RunLog(table, ttl_s, clock),
            checkpoints=CheckpointStore(table, ttl_s, clock),
            actions=ActionLedger(table, clock=clock),
        )
