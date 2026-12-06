"""The REST budget: a token bucket at 1000 a minute, configurable; any 429 halves it and pages; no retry."""

from __future__ import annotations

import httpx
import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from quantdesk_market_data.budget import DEFAULT_PER_MINUTE, FLOOR_PER_MINUTE, RateBudget
from quantdesk_market_data.errors import BudgetExhausted, RateLimited
from tests.helpers import Clock, MockData, RecordingPages, make_rest


def test_the_default_budget_is_1000_a_minute_and_configurable() -> None:
    assert DEFAULT_PER_MINUTE == 1000
    assert RateBudget(1000, monotonic=Clock()).rate_per_minute == 1000
    assert RateBudget(250, monotonic=Clock()).rate_per_minute == 250
    with pytest.raises(ValueError, match="floor"):
        RateBudget(FLOOR_PER_MINUTE - 1)


def test_the_bucket_refills_at_the_rate_and_never_beyond_its_burst() -> None:
    c = Clock()
    b = RateBudget(600, monotonic=c)  # 10 a second, burst 60
    assert sum(b.try_acquire() for _ in range(100)) == 60
    c.advance(1.0)
    assert sum(b.try_acquire() for _ in range(100)) == 10
    c.advance(3600)
    assert b.snapshot()["tokens"] == 60


def test_429_halves_the_budget_pages_and_holds_off() -> None:
    c, pages = Clock(), RecordingPages()
    b = RateBudget(1000, monotonic=c, pages=pages)
    b.on_429(retry_after_s=5)
    assert b.rate_per_minute == 500 and b.halvings == 1
    assert pages.fired_keys() == ["md-rest-429-1"] and pages.fired[0][3] == 5
    assert not b.try_acquire()  # the bucket is empty and in cooldown
    c.advance(4)
    assert not b.try_acquire()
    c.advance(2)
    assert b.try_acquire()


def test_429_pages_carry_a_code_and_no_symbol_or_price() -> None:
    pages = RecordingPages()
    RateBudget(1000, pages=pages).on_429()
    _, title, message, _ = pages.fired[0]
    assert message == "rest_429_budget_halved"
    assert title == "market data"


def test_the_budget_never_halves_below_the_floor_and_never_climbs_by_itself() -> None:
    c = Clock()
    b = RateBudget(1000, monotonic=c)
    for _ in range(12):
        b.on_429()
    assert b.rate_per_minute == FLOOR_PER_MINUTE
    c.advance(86_400)
    b.try_acquire()
    assert b.rate_per_minute == FLOOR_PER_MINUTE
    with pytest.raises(ValueError, match="default"):
        b.raise_to(2000)
    b.raise_to(500)  # the owner's step, up to the configured default only
    assert b.rate_per_minute == 500


async def test_429_from_the_data_host_halves_pages_raises_and_is_not_retried() -> None:
    pages = RecordingPages()
    mock = MockData(lambda r: httpx.Response(429, headers={"retry-after": "7"}))
    rest = make_rest(mock, pages)
    with pytest.raises(RateLimited):
        await rest.stock_latest_quote("AAPL")
    assert len(mock.requests) == 1  # no quiet retry
    assert rest.budget.rate_per_minute == 500
    assert pages.fired_keys() == ["md-rest-429-1"]
    with pytest.raises(BudgetExhausted):  # the cooldown holds the next request back
        await rest.budget.acquire(timeout_s=0.0)


async def test_acquire_raises_when_no_token_comes_in_time() -> None:
    c = Clock()
    b = RateBudget(60, monotonic=c)
    while b.try_acquire():
        pass
    with pytest.raises(BudgetExhausted):
        await b.acquire(timeout_s=0.0)


_ops = st.lists(
    st.one_of(
        st.tuples(st.just("advance"), st.floats(min_value=0, max_value=30)),
        st.tuples(st.just("take"), st.integers(min_value=1, max_value=5)),
        st.tuples(st.just("429"), st.floats(min_value=0, max_value=20)),
    ),
    max_size=200,
)


@settings(max_examples=200, deadline=None)
@given(rate=st.integers(min_value=FLOOR_PER_MINUTE, max_value=2000), ops=_ops)
def test_property_token_bucket_invariants(rate: int, ops: list[tuple[str, float]]) -> None:
    c = Clock()
    b = RateBudget(rate, monotonic=c)
    burst0 = b.capacity
    start = c()
    for op, v in ops:
        if op == "advance":
            c.advance(v)
        elif op == "take":
            b.try_acquire(int(v))
        else:
            b.on_429(v)
        snap = b.snapshot()
        assert 0 <= snap["tokens"] <= b.capacity  # never negative, never above the burst
        assert FLOOR_PER_MINUTE <= b.rate_per_minute <= rate  # only ever halved, never raised
    elapsed = c() - start
    assert b.granted_total <= burst0 + rate * elapsed / 60.0 + 1e-6  # never faster than the configured rate
