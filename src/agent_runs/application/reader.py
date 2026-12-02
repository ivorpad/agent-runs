"""Reader: tails one run's log as SSE frames for a viewer.

Replays from `after`, then follows the run with adaptive polling until a terminal event, the
viewer disconnects, or the stream cap. Detects a worker that stopped beating and ends its run.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncIterator, Awaitable, Callable

from agent_runs.application.lifecycle import finish
from agent_runs.application.policy import Finish
from agent_runs.application.stores import Stores
from agent_runs.config import Settings
from agent_runs.run_log.events import PING_FRAME, Failed, is_terminal, sse_frame
from agent_runs.run_log.polling import poll_delay
from agent_runs.runs.model import Run, RunStatus


async def tail(
    stores: Stores,
    settings: Settings,
    run: Run,
    after: int,
    *,
    is_disconnected: Callable[[], Awaitable[bool]],
    clock: Callable[[], float] = time.time,
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
) -> AsyncIterator[str]:
    """`run` is already owner-checked. Yields SSE frames."""
    cursor, started = after, clock()
    last_sent, last_stale_check = started, float("-inf")  # first heartbeat check on the first loop
    empty_streak = 0
    ended_quietly_since: float | None = None  # run is terminal and nothing new has arrived
    while clock() - started < settings.max_stream_s:
        if await is_disconnected():
            return
        events = await stores.log.read(run.run_id, cursor)
        empty_streak = 0 if events else empty_streak + 1
        for seq, event in events:
            cursor = seq
            yield sse_frame(seq, event)
            last_sent = clock()
            if is_terminal(event):
                return
        if clock() - last_stale_check >= settings.stale_check_s:
            last_stale_check = clock()
            current = await stores.runs.get(run.owner, run.run_id)
            # A viewer reconnecting after the terminal event (?after= past it) would otherwise poll
            # to the stream cap. finish() writes the status just before the terminal event, so wait
            # one more check before concluding nothing is coming.
            if current.status.is_terminal and not events:
                if ended_quietly_since is not None:
                    return
                ended_quietly_since = clock()
            if current.worker_lost(now=clock(), stale_s=settings.stale_s) and await stores.runs.claim_lost(
                current
            ):
                silent = int(clock() - (current.heartbeat_at or current.created_at))
                await finish(
                    stores,
                    current,
                    Finish(RunStatus.FAILED, Failed(f"worker lost: no heartbeat for {silent} s")),
                )
        if clock() - last_sent >= settings.ping_s:
            yield PING_FRAME
            last_sent = clock()
        await sleep(poll_delay(empty_streak, min_s=settings.poll_s, max_s=settings.poll_max_s))
    # Cap reached: the client reconnects with ?after=<last id> and continues from the log.
