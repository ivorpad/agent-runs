"""How often a reader re-reads the run log."""

from __future__ import annotations

import random
from collections.abc import Callable


def poll_delay(
    empty_streak: int,
    *,
    min_s: float,
    max_s: float,
    jitter: float = 0.2,
    rand: Callable[[], float] = random.random,
) -> float:
    """min_s while events flow, doubling per empty read up to max_s, +/- jitter so readers don't
    poll in lockstep. A quiet stretch never ends a stream; only a terminal event, a lost worker or
    the stream cap does."""
    base = min(max_s, min_s * 2.0 ** min(max(0, empty_streak), 32))  # bounded exponent: no overflow
    return base * (1 + jitter * (2 * rand() - 1))
