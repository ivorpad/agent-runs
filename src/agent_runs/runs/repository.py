"""Runs in DynamoDB. PK=run#<run_id>, SK=meta:

  owner_sub, chat_id, status, q, hops, created_at, heartbeat_at, cancel_requested, pending_input,
  ckpt_version, expires_at

Every rule is a conditional write: owner, the status machine (ALLOWED_FROM), the lost-worker claim.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any

from botocore.exceptions import ClientError

from agent_runs.infra.dynamo import call, cond_failed, get_item, owned
from agent_runs.runs.model import ALLOWED_FROM, InvalidTransition, Run, RunStatus
from agent_runs.shared.errors import AlreadyExists
from agent_runs.shared.ids import ChatId, OwnerId, RunId


def _key(run_id: RunId) -> dict[str, str]:
    return {"PK": f"run#{run_id}", "SK": "meta"}


def _parse(item: Mapping[str, Any]) -> Run:
    return Run(
        run_id=RunId(str(item["PK"]).removeprefix("run#")),
        owner=OwnerId(item["owner_sub"]),
        chat_id=ChatId(item["chat_id"]),
        status=RunStatus(item["status"]),
        question=item["q"],
        hops=int(item.get("hops", 0)),
        created_at=int(item["created_at"]),
        heartbeat_at=int(item["heartbeat_at"]) if "heartbeat_at" in item else None,
        cancel_requested=bool(item.get("cancel_requested", False)),
        pending_input=tuple(item.get("pending_input", ())),
        checkpoint_version=int(item.get("ckpt_version", 0)),
    )


@dataclass(slots=True)
class RunRepository:
    table: Any
    ttl_s: int = 7 * 86400
    clock: Callable[[], float] = time.time

    async def create(self, owner: OwnerId, run_id: RunId, chat_id: ChatId, question: str) -> None:
        """Create only. Resume goes through get(), so a mistyped id is NotFound, never a new run."""
        now = int(self.clock())
        try:
            await call(
                self.table,
                "put_item",
                Item={
                    **_key(run_id),
                    "owner_sub": owner,
                    "chat_id": chat_id,
                    "status": RunStatus.CREATED.value,
                    "q": question,
                    "hops": 0,
                    "created_at": now,
                    "expires_at": now + self.ttl_s,
                },
                ConditionExpression="attribute_not_exists(PK)",
            )
        except ClientError as e:
            if cond_failed(e):
                raise AlreadyExists(run_id) from e
            raise

    async def get(self, owner: OwnerId, run_id: RunId) -> Run:
        return _parse(owned(await get_item(self.table, _key(run_id)), owner, run_id))

    async def transition(self, owner: OwnerId, run_id: RunId, new: RunStatus) -> None:
        allowed = sorted(s.value for s in ALLOWED_FROM[new])
        placeholders = ", ".join(f":a{i}" for i in range(len(allowed)))
        try:
            await call(
                self.table,
                "update_item",
                Key=_key(run_id),
                UpdateExpression="SET #s = :new",
                ConditionExpression=f"owner_sub = :o AND #s IN ({placeholders})",
                ExpressionAttributeNames={"#s": "status"},
                ExpressionAttributeValues={
                    ":new": new.value,
                    ":o": owner,
                    **{f":a{i}": s for i, s in enumerate(allowed)},
                },
            )
        except ClientError as e:
            if not cond_failed(e):
                raise
            run = await self.get(owner, run_id)  # NotFound / Forbidden first
            raise InvalidTransition(f"{run_id}: {run.status} -> {new}") from e

    async def request_cancel(self, owner: OwnerId, run_id: RunId) -> None:
        await self._owner_update(owner, run_id, "SET cancel_requested = :t", {":t": True})

    async def queue_input(self, owner: OwnerId, run_id: RunId, text: str) -> None:
        await self._owner_update(
            owner,
            run_id,
            "SET pending_input = list_append(if_not_exists(pending_input, :empty), :t)",
            {":t": [text], ":empty": []},
        )

    async def heartbeat(self, run_id: RunId) -> None:
        await call(
            self.table,
            "update_item",
            Key=_key(run_id),
            UpdateExpression="SET heartbeat_at = :h",
            ExpressionAttributeValues={":h": int(self.clock())},
        )

    async def record_hop(
        self, run: Run, hop: int, consumed_inputs: int, checkpoint_version: int | None
    ) -> None:
        """Count a continuation and remove exactly the inputs it consumed, by index, so input queued
        meanwhile stays for the next hop."""
        sets = ["hops = :h"] + (["ckpt_version = :v"] if checkpoint_version is not None else [])
        removes = [f"pending_input[{i}]" for i in range(consumed_inputs)]
        expr = "SET " + ", ".join(sets) + (" REMOVE " + ", ".join(removes) if removes else "")
        values: dict[str, Any] = {":h": hop}
        if checkpoint_version is not None:
            values[":v"] = checkpoint_version
        await call(
            self.table,
            "update_item",
            Key=_key(run.run_id),
            UpdateExpression=expr,
            ExpressionAttributeValues=values,
        )

    async def claim_lost(self, run: Run) -> bool:
        """Fail a run whose worker stopped beating. One reader wins: the write is conditional on the
        heartbeat it judged stale, so a worker that came back keeps its run."""
        values: dict[str, Any] = {
            ":f": RunStatus.FAILED.value,
            ":r": RunStatus.RUNNING.value,
            ":c": RunStatus.CREATED.value,
        }
        if run.heartbeat_at is None:
            hb_cond = "attribute_not_exists(heartbeat_at)"
        else:
            hb_cond, values[":hb"] = "heartbeat_at = :hb", run.heartbeat_at
        try:
            await call(
                self.table,
                "update_item",
                Key=_key(run.run_id),
                UpdateExpression="SET #s = :f",
                ConditionExpression=f"(#s = :r OR #s = :c) AND {hb_cond}",
                ExpressionAttributeNames={"#s": "status"},
                ExpressionAttributeValues=values,
            )
        except ClientError as e:
            if cond_failed(e):
                return False
            raise
        return True

    async def _owner_update(self, owner: OwnerId, run_id: RunId, expr: str, values: dict[str, Any]) -> None:
        try:
            await call(
                self.table,
                "update_item",
                Key=_key(run_id),
                UpdateExpression=expr,
                ConditionExpression="owner_sub = :o",
                ExpressionAttributeValues={**values, ":o": owner},
            )
        except ClientError as e:
            if cond_failed(e):
                await self.get(owner, run_id)  # raises NotFound or Forbidden
            raise
