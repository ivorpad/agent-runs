"""The run log: an append-only, ordered list of a run's events that viewers replay and tail.

PK=run#<run_id>  SK=log               next-seq counter (its own item, not the run's)
PK=run#<run_id>  SK=evt#<seq:010d>    one event
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Any

from boto3.dynamodb.conditions import Key

from agent_runs.infra.dynamo import call
from agent_runs.run_log.events import Event, from_wire, to_wire
from agent_runs.shared.ids import RunId


def _evt(seq: int) -> str:
    return f"evt#{seq:010d}"


_EVT_LAST = _evt(9_999_999_999)


@dataclass(slots=True)
class RunLog:
    table: Any
    ttl_s: int = 7 * 86400
    clock: Callable[[], float] = time.time

    async def append(self, run_id: RunId, events: Sequence[Event]) -> int:
        """Reserve a block of sequence numbers, then write one item per event. Concurrent writers
        get disjoint ranges. Returns the last seq written (0 when there was nothing to write)."""
        if not events:
            return 0
        r = await call(
            self.table,
            "update_item",
            Key={"PK": f"run#{run_id}", "SK": "log"},
            UpdateExpression="ADD next_seq :n",
            ExpressionAttributeValues={":n": len(events)},
            ReturnValues="UPDATED_NEW",
        )
        end = int(r["Attributes"]["next_seq"])
        first, expires = end - len(events) + 1, int(self.clock()) + self.ttl_s

        def write() -> None:
            with self.table.batch_writer() as bw:
                for i, ev in enumerate(events):
                    bw.put_item(
                        Item={
                            "PK": f"run#{run_id}",
                            "SK": _evt(first + i),
                            "seq": first + i,
                            "e": to_wire(ev),
                            "expires_at": expires,
                        }
                    )

        await asyncio.to_thread(write)
        return end

    async def read(self, run_id: RunId, after: int) -> list[tuple[int, Event]]:
        """Events with seq > after, in order. Bounded at both ends: other items share the partition."""
        r = await call(
            self.table,
            "query",
            ConsistentRead=True,
            KeyConditionExpression=Key("PK").eq(f"run#{run_id}")
            & Key("SK").between(_evt(after + 1), _EVT_LAST),
        )
        return [(int(it["seq"]), from_wire(it["e"])) for it in r["Items"]]
