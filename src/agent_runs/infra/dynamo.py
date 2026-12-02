"""Small helpers shared by the DynamoDB repositories. All contexts use one table, PK (S) + SK (S),
TTL attribute `expires_at`; each repository owns its own key prefix."""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from typing import Any

from botocore.exceptions import ClientError

from agent_runs.shared.errors import Forbidden, NotFound
from agent_runs.shared.ids import OwnerId


def cond_failed(e: ClientError) -> bool:
    return bool(e.response["Error"]["Code"] == "ConditionalCheckFailedException")


async def call(table: Any, method: str, **kw: Any) -> Any:
    """Run a blocking boto3 Table call off the event loop."""
    return await asyncio.to_thread(getattr(table, method), **kw)


async def get_item(table: Any, key: Mapping[str, str]) -> dict[str, Any] | None:
    r = await call(table, "get_item", Key=dict(key), ConsistentRead=True)
    item: dict[str, Any] | None = r.get("Item")
    return item


def owned(item: Mapping[str, Any] | None, owner: OwnerId, what: str) -> Mapping[str, Any]:
    """The owner check every read of owned data goes through."""
    if item is None:
        raise NotFound(what)
    if item.get("owner_sub") != owner:
        raise Forbidden(what)
    return item
