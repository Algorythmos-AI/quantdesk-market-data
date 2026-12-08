"""The event-loop lag monitor: lag is how late a one-second sleep woke; max, p99 and the over-threshold count."""

from __future__ import annotations

import asyncio
import logging

import pytest

from quantdesk_market_data.looplag import LoopLag


class Script:
    """A clock and a sleep whose wakes are late by the scripted amounts; the task is cancelled when they run out."""

    def __init__(self, lags: list[float]) -> None:
        self.t, self.lags = 0.0, list(lags)

    def monotonic(self) -> float:
        return self.t

    async def sleep(self, s: float) -> None:
        if not self.lags:
            raise asyncio.CancelledError
        self.t += s + self.lags.pop(0)
        await asyncio.sleep(0)


async def test_lag_is_actual_minus_expected_with_a_warning_only_over_half_a_second(
    caplog: pytest.LogCaptureFixture,
) -> None:
    sc = Script([0.0, 0.02, 0.7, 0.01, 1.3])
    lag = LoopLag(monotonic=sc.monotonic, sleep=sc.sleep)
    with caplog.at_level(logging.WARNING, logger="qd"), pytest.raises(asyncio.CancelledError):
        await lag.run()
    assert lag.samples == 5 and lag.over == 2 and lag.snapshot()["max_ms"] == 1300
    assert lag.take_tick_max_ms() == 1300 and lag.take_tick_max_ms() == 0  # the per-tick max resets when read
    warnings = [r for r in caplog.records if r.getMessage() == "event loop lag"]
    assert [r.__dict__["lag_ms"] for r in warnings] == [700, 1300]
    assert all(set(r.__dict__) & {"symbol", "price"} == set() for r in warnings)


def test_p99_comes_from_the_fixed_histogram() -> None:
    lag = LoopLag()
    assert lag.snapshot() == {"max_ms": 0, "p99_ms": 0, "over": 0, "n": 0}
    for _ in range(99):
        lag.observe(0.001)
    lag.observe(5.0)
    assert lag.p99_s() == 0.01  # the 99th of 100 samples sits in the first 10 ms bucket
    for _ in range(100):
        lag.observe(2.004)
    assert lag.p99_s() == 2.01 and lag.snapshot()["p99_ms"] == 2010 and lag.snapshot()["max_ms"] == 5000
    lag.observe(50.0)  # beyond the histogram: the bucket holds it, p99 is then the max
    assert lag._hist[-1] == 1
    for _ in range(300):
        lag.observe(40.0)
    assert lag.p99_s() == 50.0
    lag.observe(-0.5)  # a clock going backwards is a zero lag, never a negative one
    assert lag._hist[0] == 100
