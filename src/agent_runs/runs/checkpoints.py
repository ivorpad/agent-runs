"""Run checkpoints: the Agents SDK RunState a continuation resumes from.

  PK=run#<run_id>  SK=state   gzip JSON, version, schema, owner_sub

Version-guarded, so a second worker holding an old version can't overwrite a newer checkpoint.
The run context is never stored: it may hold identity or secrets.
"""

from __future__ import annotations

import gzip
import json
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any

from agents import Agent, RunState
from botocore.exceptions import ClientError

from agent_runs.infra.dynamo import call, cond_failed, get_item, owned
from agent_runs.runs.model import StaleCheckpoint
from agent_runs.shared.ids import OwnerId, RunId

SIZE_LIMIT = 350_000  # bytes gzipped; DynamoDB's hard item limit is 400 KB


def _key(run_id: RunId) -> dict[str, str]:
    return {"PK": f"run#{run_id}", "SK": "state"}


@dataclass(slots=True)
class CheckpointStore:
    table: Any
    ttl_s: int = 7 * 86400
    clock: Callable[[], float] = time.time

    async def save(
        self, owner: OwnerId, run_id: RunId, state: RunState[Any, Any], expected_version: int
    ) -> int:
        """Returns the new version. A dict run context bypasses context_serializer
        (openai-agents 0.26), so it is blanked here; the approval records beside it stay."""
        data = state.to_json(context_serializer=lambda _ctx: {})
        data["context"]["context"] = {}
        gz = gzip.compress(json.dumps(data).encode())
        if len(gz) > SIZE_LIMIT:
            raise ValueError(f"checkpoint is {len(gz):,} bytes gzipped, over the item limit")
        new = expected_version + 1
        try:
            await call(
                self.table,
                "put_item",
                Item={
                    **_key(run_id),
                    "owner_sub": owner,
                    "version": new,
                    "body_gz": gz,
                    "schema": data.get("$schemaVersion"),
                    "expires_at": int(self.clock()) + self.ttl_s,
                },
                ConditionExpression="attribute_not_exists(PK) OR (version = :v AND owner_sub = :o)",
                ExpressionAttributeValues={":v": expected_version, ":o": owner},
            )
        except ClientError as e:
            if cond_failed(e):
                raise StaleCheckpoint(run_id) from e
            raise
        return new

    async def load(
        self, owner: OwnerId, run_id: RunId, agent: Agent[Any], context: Mapping[str, Any]
    ) -> RunState[Any, Any]:
        """`context` is the fresh, trusted run context (identity, secrets) for this invocation."""
        item = owned(await get_item(self.table, _key(run_id)), owner, f"{run_id} checkpoint")
        data = json.loads(gzip.decompress(bytes(item["body_gz"])))
        return await RunState.from_json(agent, data, context_override=dict(context))
