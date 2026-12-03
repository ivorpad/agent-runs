"""Chats in DynamoDB. PK=chat#<chat_id>, SK=meta: owner_sub, conversation_id, active_run_id, lease_until.

The lease gives one run at a time the chat (OpenAI rejects concurrent requests on a conversation);
a lease left by a dead worker expires on its own.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any

from botocore.exceptions import ClientError

from agent_runs.chats.model import Chat, ChatBusy
from agent_runs.infra.dynamo import call, cond_failed, get_item, owned
from agent_runs.shared.errors import AlreadyExists
from agent_runs.shared.ids import ChatId, ConversationId, OwnerId, RunId


def _key(chat_id: ChatId) -> dict[str, str]:
    return {"PK": f"chat#{chat_id}", "SK": "meta"}


def _parse(item: Mapping[str, Any]) -> Chat:
    active = item.get("active_run_id")
    return Chat(
        chat_id=ChatId(str(item["PK"]).removeprefix("chat#")),
        owner=OwnerId(item["owner_sub"]),
        conversation_id=ConversationId(item["conversation_id"]),
        active_run_id=RunId(active) if active else None,
    )


@dataclass(slots=True)
class ChatRepository:
    table: Any
    clock: Callable[[], float] = time.time

    async def create(self, owner: OwnerId, chat_id: ChatId, conversation_id: ConversationId) -> None:
        try:
            await call(
                self.table,
                "put_item",
                Item={**_key(chat_id), "owner_sub": owner, "conversation_id": conversation_id},
                ConditionExpression="attribute_not_exists(PK)",
            )
        except ClientError as e:
            if cond_failed(e):
                raise AlreadyExists(chat_id) from e
            raise

    async def get(self, owner: OwnerId, chat_id: ChatId) -> Chat:
        return _parse(owned(await get_item(self.table, _key(chat_id)), owner, chat_id))

    async def claim(self, owner: OwnerId, chat_id: ChatId, run_id: RunId, lease_s: int) -> Chat:
        """Give run_id the chat. Idempotent for the holder; ChatBusy while another run holds a live lease."""
        now = int(self.clock())
        try:
            r = await call(
                self.table,
                "update_item",
                Key=_key(chat_id),
                UpdateExpression="SET active_run_id = :r, lease_until = :l",
                ConditionExpression="owner_sub = :o AND (attribute_not_exists(active_run_id) "
                "OR active_run_id = :r OR lease_until < :now)",
                ExpressionAttributeValues={":r": run_id, ":l": now + lease_s, ":o": owner, ":now": now},
                ReturnValues="ALL_NEW",
            )
        except ClientError as e:
            if not cond_failed(e):
                raise
            chat = await self.get(owner, chat_id)  # NotFound / Forbidden first
            raise ChatBusy(f"{chat_id} is held by run {chat.active_run_id}") from e
        return _parse(r["Attributes"])

    async def hand_over(self, chat_id: ChatId, from_run: RunId, to_run: RunId, lease_s: int) -> None:
        """Pass the chat straight from an ending run to its successor, so no other run can take it in
        between. ChatBusy when from_run no longer holds it (its lease expired and another run took it)."""
        now = int(self.clock())
        try:
            await call(
                self.table,
                "update_item",
                Key=_key(chat_id),
                UpdateExpression="SET active_run_id = :to, lease_until = :l",
                ConditionExpression="active_run_id = :from",
                ExpressionAttributeValues={":to": to_run, ":from": from_run, ":l": now + lease_s},
            )
        except ClientError as e:
            if cond_failed(e):
                raise ChatBusy(f"{chat_id} is no longer held by run {from_run}") from e
            raise

    async def release(self, chat_id: ChatId, run_id: RunId) -> None:
        """Only the holder releases; after an expired lease another run may already hold it."""
        try:
            await call(
                self.table,
                "update_item",
                Key=_key(chat_id),
                UpdateExpression="REMOVE active_run_id, lease_until",
                ConditionExpression="active_run_id = :r",
                ExpressionAttributeValues={":r": run_id},
            )
        except ClientError as e:
            if not cond_failed(e):
                raise
