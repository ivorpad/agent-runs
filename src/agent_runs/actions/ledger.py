"""Once-only side effects. Wrap any tool that changes something outside the system (a charge, a
refund, a booking, an email) so a crash-and-resume cannot repeat it.

  PK=action#<key>  SK=action   owner_sub, status started|completed, result, lease_until, run_id, tool
"""

from __future__ import annotations

import hashlib
import json
import time
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from typing import Any

from botocore.exceptions import ClientError

from agent_runs.infra.dynamo import call, cond_failed, get_item, owned
from agent_runs.shared.errors import Conflict, DomainError
from agent_runs.shared.ids import OwnerId, RunId


class ActionInProgress(Conflict):
    """Another attempt holds a live claim on this action."""


class ActionUncertain(DomainError):
    """An attempt started and never recorded an outcome. Ask the provider (by idempotency key),
    then complete() or reset(); never retry blindly."""


class SideEffectRejected(Exception):
    """Raise from the provider call when the provider confirms it did NOT perform the action."""


def action_key(run_id: RunId, tool: str, args: Mapping[str, Any]) -> str:
    canon = json.dumps({"run": run_id, "tool": tool, "args": args}, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canon.encode()).hexdigest()[:40]


def _key(key: str) -> dict[str, str]:
    return {"PK": f"action#{key}", "SK": "action"}


@dataclass(slots=True)
class ActionLedger:
    table: Any
    record_ttl_s: int = 30 * 86400
    clock: Callable[[], float] = time.time

    async def once(
        self,
        owner: OwnerId,
        run_id: RunId,
        tool: str,
        args: Mapping[str, Any],
        perform: Callable[[str], Awaitable[str]],
        lease_s: int = 120,
    ) -> str:
        """Claim, then perform. `perform` gets the idempotency key and must pass it to the provider.
        A replay returns the stored result."""
        key, now = action_key(run_id, tool, args), int(self.clock())
        try:
            await call(
                self.table,
                "put_item",
                Item={
                    **_key(key),
                    "owner_sub": owner,
                    "status": "started",
                    "run_id": run_id,
                    "tool": tool,
                    "lease_until": now + lease_s,
                    "expires_at": now + self.record_ttl_s,
                },
                ConditionExpression="attribute_not_exists(PK)",
            )
        except ClientError as e:
            if not cond_failed(e):
                raise
            item = owned(await get_item(self.table, _key(key)), owner, f"action {key}")
            if item["status"] == "completed":
                return str(item["result"])
            if int(item["lease_until"]) > now:
                raise ActionInProgress(key) from e
            raise ActionUncertain(key) from e
        try:
            result = await perform(key)
        except SideEffectRejected:
            await self.reset(owner, key)
            raise
        await self.complete(owner, key, result)
        return result

    async def complete(self, owner: OwnerId, key: str, result: str) -> None:
        await call(
            self.table,
            "update_item",
            Key=_key(key),
            UpdateExpression="SET #s = :c, #r = :res",
            ConditionExpression="owner_sub = :o AND #s = :st",
            ExpressionAttributeNames={"#s": "status", "#r": "result"},
            ExpressionAttributeValues={":c": "completed", ":res": result, ":o": owner, ":st": "started"},
        )

    async def reset(self, owner: OwnerId, key: str) -> None:
        """After reconciliation shows the provider never performed it: allow a new attempt."""
        await call(
            self.table,
            "delete_item",
            Key=_key(key),
            ConditionExpression="owner_sub = :o AND #s = :st",
            ExpressionAttributeNames={"#s": "status"},
            ExpressionAttributeValues={":o": owner, ":st": "started"},
        )
