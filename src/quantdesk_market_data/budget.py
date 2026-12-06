# Ported from trading-lab-research@96b66c09 src/wt/data/alpaca.py (RateLimiter); changes: injected-clock token bucket, 1000/min default, any 429 halves the budget and pages, no sleep-and-retry, no automatic climb back.
"""The REST budget: a token bucket that starts at 1,000 calls a minute (10% of the login's 10,000).

The login's data limit is shared with production, which treats a 429 as a final refusal. So here a 429 is never
retried quietly: the budget is halved (down to a floor), the owner is paged, and the bucket stays halved until the
owner raises it (`raise_to`, called only from configuration, never automatically). The bucket holds at most
`burst` tokens (10% of the minute's budget by default), so a burst cannot spend a whole minute at once.
"""

from __future__ import annotations

import asyncio
import collections
import time
from collections.abc import Callable
from typing import Any, Final

from quantdesk_market_data.errors import BudgetExhausted
from quantdesk_market_data.pages import Pages, page

DEFAULT_PER_MINUTE: Final = 1000
FLOOR_PER_MINUTE: Final = 10
BURST_FRACTION: Final = 0.10
MAX_COOLDOWN_S: Final = 300.0


class RateBudget:
    def __init__(
        self,
        per_minute: int = DEFAULT_PER_MINUTE,
        *,
        monotonic: Callable[[], float] = time.monotonic,
        pages: Pages | None = None,
        floor: int = FLOOR_PER_MINUTE,
        burst_fraction: float = BURST_FRACTION,
    ) -> None:
        if per_minute < floor or floor < 1 or not 0 < burst_fraction <= 1:
            raise ValueError("the budget must be at least the floor, and the burst a fraction of a minute")
        self.default_per_minute = per_minute
        self.floor = floor
        self.burst_fraction = burst_fraction
        self.rate_per_minute = per_minute
        self.halvings = 0
        self.last_429_at: float | None = None
        self.granted_total = 0
        self._monotonic = monotonic
        self._pages = pages
        self._tokens = float(self.capacity)
        self._stamp = monotonic()
        self._blocked_until = 0.0
        self._grants: collections.deque[float] = collections.deque()

    @property
    def capacity(self) -> int:
        return max(1, int(self.rate_per_minute * self.burst_fraction))

    def _refill(self) -> None:
        now = self._monotonic()
        elapsed = max(0.0, now - self._stamp)
        self._stamp = now
        self._tokens = min(float(self.capacity), self._tokens + elapsed * self.rate_per_minute / 60.0)

    def try_acquire(self, n: int = 1) -> bool:
        """Take `n` tokens now, or none."""
        if n < 1:
            raise ValueError("n must be at least 1")
        self._refill()
        now = self._monotonic()
        if now < self._blocked_until or n > self.capacity or self._tokens < n:
            return False
        self._tokens -= n
        self.granted_total += n
        self._grants.extend([now] * n)
        return True

    def wait_time(self, n: int = 1) -> float:
        """Seconds until `n` tokens could be had (a cooldown after a 429 counts)."""
        self._refill()
        now = self._monotonic()
        need = max(0.0, n - self._tokens) * 60.0 / self.rate_per_minute
        return max(need, self._blocked_until - now, 0.0)

    async def acquire(self, n: int = 1, timeout_s: float = 10.0) -> None:
        """Wait for `n` tokens up to `timeout_s`, then raise BudgetExhausted. The request is not sent on a raise."""
        if n > self.capacity:
            raise BudgetExhausted("BUDGET_BURST", "more than one burst asked for at once")
        deadline = self._monotonic() + timeout_s
        while not self.try_acquire(n):
            wait = self.wait_time(n)
            if self._monotonic() + wait > deadline:
                raise BudgetExhausted("BUDGET_EXHAUSTED", "no request token within the wait")
            await asyncio.sleep(min(max(wait, 0.01), 1.0))

    def on_429(self, retry_after_s: float | None = None) -> None:
        """Alpaca said 429: halve the budget, empty the bucket, hold off for Retry-After, and page."""
        now = self._monotonic()
        self.rate_per_minute = max(self.floor, self.rate_per_minute // 2)
        self.halvings += 1
        self.last_429_at = now
        self._tokens = 0.0
        self._stamp = now
        cool = min(MAX_COOLDOWN_S, retry_after_s) if retry_after_s and retry_after_s > 0 else 1.0
        self._blocked_until = max(self._blocked_until, now + cool)
        page(
            self._pages, f"md-rest-429-{self.halvings}", "REST_429_BUDGET_HALVED", 5
        )  # a key per halving: each one pages

    def raise_to(self, per_minute: int) -> None:
        """The owner's step up (configuration only; nothing calls this on its own). Never above the default."""
        if not self.floor <= per_minute <= self.default_per_minute:
            raise ValueError("the budget may be raised only up to its configured default")
        self.rate_per_minute = per_minute
        self._tokens = min(self._tokens, float(self.capacity))

    def used_last_minute(self) -> int:
        now = self._monotonic()
        while self._grants and now - self._grants[0] > 60.0:
            self._grants.popleft()
        return len(self._grants)

    def snapshot(self) -> dict[str, Any]:
        self._refill()
        return {
            "rate_per_min": self.rate_per_minute,
            "default_per_min": self.default_per_minute,
            "burst": self.capacity,
            "tokens": int(self._tokens),
            "used_last_min": self.used_last_minute(),
            "halvings": self.halvings,
            "cooldown_s": round(max(0.0, self._blocked_until - self._monotonic()), 1),
        }
