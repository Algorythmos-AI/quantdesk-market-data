"""The event-loop lag monitor: one task sleeps a second at a time and records how late it woke (actual minus expected).

Every stall of the loop thread shows here as lag, whatever caused it, so the P2 sessions can tell whether the loop is
clear. Numbers only: a warning (`lag_ms`, no symbol or price) when a wake is later than `WARN_S`, max and p99 since
start from a fixed histogram (10 ms buckets to 10 s, one bucket beyond), and the max since the last heartbeat tick for
the ledger. The monitor never raises and holds nothing that grows.
"""

from __future__ import annotations

import asyncio
import logging
import math
import time
from collections.abc import Awaitable, Callable
from typing import Final

log = logging.getLogger("qd")
INTERVAL_S: Final = 1.0
WARN_S: Final = 0.5
BUCKET_MS: Final = 10
BUCKETS: Final = 1000  # 0 to 10 s in 10 ms steps; index BUCKETS holds every slower wake


class LoopLag:
    def __init__(
        self,
        *,
        interval_s: float = INTERVAL_S,
        warn_s: float = WARN_S,
        monotonic: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        self.interval_s, self.warn_s = interval_s, warn_s
        self._monotonic, self._sleep = monotonic, sleep
        self._hist = [0] * (BUCKETS + 1)
        self.samples = 0
        self.max_s = 0.0
        self.over = 0  # wakes later than warn_s
        self._tick_max_s = 0.0

    def observe(self, lag_s: float) -> None:
        lag = max(0.0, lag_s)
        ms = round(lag * 1000)
        self.samples += 1
        self._hist[min(ms // BUCKET_MS, BUCKETS)] += 1
        self.max_s = max(self.max_s, lag)
        self._tick_max_s = max(self._tick_max_s, lag)
        if lag > self.warn_s:
            self.over += 1
            log.warning("event loop lag", extra={"lag_ms": ms})

    def p99_ms(self) -> int:
        """The upper edge of the bucket holding the 99th percentile; the max when it lies beyond the histogram."""
        if self.samples == 0:
            return 0
        need, seen = math.ceil(0.99 * self.samples), 0
        for i, count in enumerate(self._hist[:BUCKETS]):
            seen += count
            if seen >= need:
                return (i + 1) * BUCKET_MS
        return round(self.max_s * 1000)

    def p99_s(self) -> float:
        return self.p99_ms() / 1000

    def take_tick_max_ms(self) -> int:
        """The worst wake since the last call (the heartbeat reads it once a tick)."""
        v, self._tick_max_s = self._tick_max_s, 0.0
        return round(v * 1000)

    def snapshot(self) -> dict[str, int]:
        return {"max_ms": round(self.max_s * 1000), "p99_ms": self.p99_ms(), "over": self.over, "n": self.samples}

    async def run(self) -> None:
        while True:
            expected = self._monotonic() + self.interval_s
            await self._sleep(self.interval_s)
            self.observe(self._monotonic() - expected)
