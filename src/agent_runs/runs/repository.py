"""Runs in DynamoDB. PK=run#<run_id>, SK=meta:

  owner_sub, chat_id, status, q, hops, queued_at, heartbeat_at, cancel_requested, pending_input,
  ckpt_version, expires_at, active_owner

active_owner is set while the run is live and removed by the write that ends it, so the sparse
`active` index (KEYS_ONLY, hash key active_owner) lists exactly an owner's live runs. The index is
eventually consistent: concurrent starts by one owner can briefly exceed the per-owner cap.

Every rule is a conditional write: owner, the status machine (ALLOWED_FROM), the hop a worker may
take, the stalled-run claim. Entering QUEUED stamps queued_at and entering RUNNING stamps
heartbeat_at, in the same write, so a wait is always judged by the clock that started it.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any

from boto3.dynamodb.conditions import Key
from botocore.exceptions import ClientError

from agent_runs.infra.dynamo import call, cond_failed, get_item, owned
from agent_runs.runs.model import ALLOWED_FROM, InvalidTransition, Run, RunStatus
from agent_runs.shared.errors import AlreadyExists, Conflict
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
        queued_at=int(item["queued_at"]),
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
                    "status": RunStatus.QUEUED.value,
                    "q": question,
                    "hops": 0,
                    "queued_at": now,
                    "expires_at": now + self.ttl_s,
                    "active_owner": owner,
                },
                ConditionExpression="attribute_not_exists(PK)",
            )
        except ClientError as e:
            if cond_failed(e):
                raise AlreadyExists(run_id) from e
            raise

    async def get(self, owner: OwnerId, run_id: RunId) -> Run:
        return _parse(owned(await get_item(self.table, _key(run_id)), owner, run_id))

    async def active(self, owner: OwnerId) -> list[RunId]:
        """The owner's live runs (queued or running), from the sparse index. Eventually consistent."""
        r = await call(
            self.table, "query", IndexName="active", KeyConditionExpression=Key("active_owner").eq(owner)
        )
        return [RunId(str(it["PK"]).removeprefix("run#")) for it in r["Items"]]

    async def take(self, owner: OwnerId, run_id: RunId, hop: int) -> Run:
        """A worker takes a queued run for the hop its message names, unless a cancel came first.
        InvalidTransition for anything else: a duplicate or late message, or a cancelled run."""
        try:
            r = await call(
                self.table,
                "update_item",
                Key=_key(run_id),
                UpdateExpression="SET #s = :r, heartbeat_at = :now",
                ConditionExpression="owner_sub = :o AND #s = :q AND hops = :h "
                "AND (attribute_not_exists(cancel_requested) OR cancel_requested = :f)",
                ExpressionAttributeNames={"#s": "status"},
                ExpressionAttributeValues={
                    ":r": RunStatus.RUNNING.value,
                    ":q": RunStatus.QUEUED.value,
                    ":h": hop,
                    ":f": False,
                    ":o": owner,
                    ":now": int(self.clock()),
                },
                ReturnValues="ALL_NEW",
            )
        except ClientError as e:
            if not cond_failed(e):
                raise
            run = await self.get(owner, run_id)  # NotFound / Forbidden first
            raise InvalidTransition(f"{run_id}: {run.status} at hop {run.hops}, not queued for {hop}") from e
        return _parse(r["Attributes"])

    async def end(
        self, owner: OwnerId, run_id: RunId, new: RunStatus, *, only_from: RunStatus | None = None
    ) -> tuple[str, ...]:
        """Move to a terminal status and remove the pending input in the same write. Returns the
        input removed, so whoever ends the run hands it on exactly once (lifecycle.finish).
        only_from narrows the statuses it may end from (a cancel ends a run only while queued)."""
        assert new.is_terminal, new
        allowed = sorted(s.value for s in ALLOWED_FROM[new] if only_from in (None, s))
        placeholders = ", ".join(f":a{i}" for i in range(len(allowed)))
        try:
            r = await call(
                self.table,
                "update_item",
                Key=_key(run_id),
                UpdateExpression="SET #s = :new REMOVE pending_input, active_owner",
                ConditionExpression=f"owner_sub = :o AND #s IN ({placeholders})",
                ExpressionAttributeNames={"#s": "status"},
                ExpressionAttributeValues={
                    ":new": new.value,
                    ":o": owner,
                    **{f":a{i}": s for i, s in enumerate(allowed)},
                },
                ReturnValues="ALL_OLD",
            )
        except ClientError as e:
            if not cond_failed(e):
                raise
            run = await self.get(owner, run_id)  # NotFound / Forbidden first
            raise InvalidTransition(f"{run_id}: {run.status} -> {new}") from e
        return tuple(r.get("Attributes", {}).get("pending_input", ()))

    async def request_cancel(self, owner: OwnerId, run_id: RunId) -> None:
        """Cancel the run and every input sent before the cancel, as a chat app's Stop does: nothing
        starts again on its own. queue_input refuses input from here on (the client keeps the text
        and sends it once the run has ended)."""
        await self._owner_update(
            owner, run_id, "SET cancel_requested = :t REMOVE pending_input", {":t": True}
        )

    async def queue_input(self, owner: OwnerId, run_id: RunId, text: str) -> None:
        """Steer a live run. A run that already ended raises InvalidTransition (nothing would read
        it); a run that is being cancelled raises Conflict (409: send again once it has ended)."""
        try:
            await call(
                self.table,
                "update_item",
                Key=_key(run_id),
                UpdateExpression="SET pending_input = list_append(if_not_exists(pending_input, :empty), :t)",
                ConditionExpression="owner_sub = :o AND #s IN (:q, :r) "
                "AND (attribute_not_exists(cancel_requested) OR cancel_requested = :f)",
                ExpressionAttributeNames={"#s": "status"},
                ExpressionAttributeValues={
                    ":t": [text],
                    ":empty": [],
                    ":f": False,
                    ":o": owner,
                    ":q": RunStatus.QUEUED.value,
                    ":r": RunStatus.RUNNING.value,
                },
            )
        except ClientError as e:
            if not cond_failed(e):
                raise
            run = await self.get(owner, run_id)  # NotFound / Forbidden first
            if run.cancel_requested and not run.status.is_terminal:
                raise Conflict(
                    f"{run_id} is being cancelled: send the message again once it has ended"
                ) from e
            raise InvalidTransition(f"{run_id} is {run.status}: input needs a new run") from e

    async def heartbeat(self, run_id: RunId) -> bool:
        """False once the run is no longer running (it was reaped or ended): the worker must stop."""
        try:
            await call(
                self.table,
                "update_item",
                Key=_key(run_id),
                UpdateExpression="SET heartbeat_at = :h",
                ConditionExpression="#s = :r",
                ExpressionAttributeNames={"#s": "status"},
                ExpressionAttributeValues={":h": int(self.clock()), ":r": RunStatus.RUNNING.value},
            )
        except ClientError as e:
            if cond_failed(e):
                return False
            raise
        return True

    async def record_hop(
        self, run: Run, hop: int, consumed_inputs: int, checkpoint_version: int | None
    ) -> None:
        """Count a continuation and put the run back in QUEUED for the next worker. Removes exactly
        the inputs it consumed, by index, so input queued meanwhile stays for the next hop."""
        sets = ["hops = :h", "#s = :q", "queued_at = :now"]
        sets += ["ckpt_version = :v"] if checkpoint_version is not None else []
        removes = [f"pending_input[{i}]" for i in range(consumed_inputs)]
        expr = "SET " + ", ".join(sets) + (" REMOVE " + ", ".join(removes) if removes else "")
        values: dict[str, Any] = {
            ":h": hop,
            ":q": RunStatus.QUEUED.value,
            ":r": RunStatus.RUNNING.value,
            ":now": int(self.clock()),
        }
        if checkpoint_version is not None:
            values[":v"] = checkpoint_version
        try:
            await call(
                self.table,
                "update_item",
                Key=_key(run.run_id),
                UpdateExpression=expr,
                ConditionExpression="#s = :r",
                ExpressionAttributeNames={"#s": "status"},
                ExpressionAttributeValues=values,
            )
        except ClientError as e:
            if cond_failed(e):
                raise InvalidTransition(f"{run.run_id}: hop from a run that is no longer running") from e
            raise

    async def claim_stalled(self, run: Run) -> bool:
        """Fail a run judged stalled (Run.stalled). One reader wins: the write is conditional on the
        status and timestamps it judged, so a worker that took or beat the run meanwhile keeps it."""
        values: dict[str, Any] = {":f": RunStatus.FAILED.value, ":s": run.status.value, ":q": run.queued_at}
        if run.heartbeat_at is None:
            hb_cond = "attribute_not_exists(heartbeat_at)"
        else:
            hb_cond, values[":hb"] = "heartbeat_at = :hb", run.heartbeat_at
        try:
            await call(
                self.table,
                "update_item",
                Key=_key(run.run_id),
                UpdateExpression="SET #s = :f REMOVE active_owner",
                ConditionExpression=f"#s = :s AND queued_at = :q AND {hb_cond}",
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
