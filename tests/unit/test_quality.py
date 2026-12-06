"""Data-quality checks: stale, crossed/locked, future-dated (#725), bad tick by SIP condition code, gap."""

from __future__ import annotations

import datetime as dt
from typing import Any, cast

import httpx
import pytest
from quantdesk_core.clock import ClockError

from quantdesk_market_data.models import Quote, Trade, quote_from, trade_from
from quantdesk_market_data.quality import (
    check_bars_gap,
    check_quote,
    check_trade,
    longest_run,
    missing_bars,
)
from tests.helpers import T0, MockData, make_rest


def q(kind: str = "stock", bid: float | None = 10.0, ask: float | None = 10.02, age: float = 0.5, **kw: Any) -> Quote:
    ts = T0 - dt.timedelta(seconds=age)
    base: dict[str, object] = {"bp": bid, "ap": ask, "bs": 1, "as": 1, "t": ts.isoformat()}
    base.update(kw)
    return quote_from("XYZ" if kind == "stock" else "AAPL261218C00200000", base, kind, T0)  # type: ignore[arg-type]


def test_a_fresh_two_sided_quote_passes() -> None:
    assert check_quote(q(), T0).ok
    assert check_quote(q("option", age=4.9), T0).ok


def test_stale_stock_quote_over_2_seconds_is_refused() -> None:
    assert check_quote(q(age=2.0), T0).ok
    assert check_quote(q(age=2.5), T0).codes == ("QUOTE_STALE",)


def test_stale_option_quote_over_5_seconds_is_refused() -> None:
    assert check_quote(q("option", age=5.0), T0).ok
    assert check_quote(q("option", age=5.5), T0).codes == ("QUOTE_STALE",)
    assert check_quote(q("option", age=3.0), T0, max_age_s=2.0).codes == ("QUOTE_STALE",)


def test_pr725_future_dated_stock_quote_is_refused_not_counted_fresh() -> None:
    assert check_quote(q(age=-1.0), T0).ok  # within the 2 s tolerance for clock skew
    assert check_quote(q(age=-2.5), T0).codes == ("QUOTE_FUTURE",)
    assert check_quote(q(age=-3600.0), T0).codes == ("QUOTE_FUTURE",)


def test_pr725_future_dated_option_quote_is_refused() -> None:
    assert check_quote(q("option", age=-2.5), T0).codes == ("QUOTE_FUTURE",)


def test_pr725_a_quote_with_no_readable_time_is_refused() -> None:
    assert check_quote(q(t="not a time"), T0).codes == ("QUOTE_NO_TIME",)
    assert check_quote(q(t="2026-11-30T15:00:00"), T0).codes == ("QUOTE_NO_TIME",)  # naive is no time


async def test_pr725_a_future_dated_quote_from_the_rest_path_is_refused() -> None:
    future = (T0 + dt.timedelta(minutes=5)).isoformat()
    doc = {"quote": {"bp": 10, "ap": 10.02, "bs": 1, "as": 1, "t": future}}
    rest = make_rest(MockData(lambda r: httpx.Response(200, json=doc)))
    quote = await rest.stock_latest_quote("XYZ")
    assert quote.source == "rest"
    assert check_quote(quote, T0).codes == ("QUOTE_FUTURE",)


def test_crossed_quote_is_refused() -> None:
    assert check_quote(q(bid=10.05, ask=10.0), T0).codes == ("QUOTE_CROSSED",)
    assert check_quote(q("option", bid=2.0, ask=1.9), T0).codes == ("QUOTE_CROSSED",)


def test_locked_quote_is_refused() -> None:
    assert check_quote(q(bid=10.0, ask=10.0), T0).codes == ("QUOTE_LOCKED",)


def test_one_sided_or_zero_priced_quote_is_refused() -> None:
    assert check_quote(q(bid=0, ask=10.0), T0).codes == ("QUOTE_NOT_TWO_SIDED",)  # alpaca: 0 means no active bid
    assert check_quote(q(bid=10.0, ask=None), T0).codes == ("QUOTE_NOT_TWO_SIDED",)


def test_a_priced_side_with_no_size_is_refused() -> None:
    assert check_quote(q(**cast(dict[str, Any], {"as": 0})), T0).codes == ("QUOTE_NO_SIZE",)


def test_a_naive_clock_is_refused() -> None:
    with pytest.raises(ClockError):
        check_quote(q(), dt.datetime(2026, 11, 30, 15, 0, 0))


def trade(conds: list[str] | str, price: float | None = 10.0, size: int = 100, age: float = 1.0) -> Trade:
    ts = T0 - dt.timedelta(seconds=age)
    return trade_from(
        "XYZ", {"p": price, "s": size, "c": conds, "t": ts.isoformat(), "x": "K", "i": 1, "z": "C"}, "stock", T0
    )


def test_a_regular_trade_print_passes() -> None:
    assert check_trade(trade(["@", "F", "T", "I"]), T0).ok


@pytest.mark.parametrize("cond", ["Z", "U", "4", "7", "V", "W", "C", "N", "R", "P", "H", "G"])
def test_bad_tick_by_sip_condition_code(cond: str) -> None:
    assert check_trade(trade(["@", cond]), T0).codes == ("TICK_BAD_CONDITION",)


def test_bad_tick_with_no_price_size_or_a_future_time() -> None:
    assert check_trade(trade(["@"], price=0), T0).codes == ("TICK_NO_PRICE",)
    assert check_trade(trade(["@"], size=0), T0).codes == ("TICK_NO_SIZE",)
    assert check_trade(trade(["@"], age=-30), T0).codes == ("TICK_FUTURE",)


def test_gap_missing_minute_bars_are_found_and_a_long_run_is_flagged() -> None:
    step = dt.timedelta(minutes=1)
    first = dt.datetime(2026, 11, 30, 14, 30, tzinfo=dt.UTC)
    last = first + dt.timedelta(minutes=20)
    have = [first + step * i for i in range(20) if i not in (5, 6, 7, 8, 9, 10, 11)]
    miss = missing_bars(have, step, first, last)
    assert len(miss) == 7 and longest_run(miss, step) == 7
    assert check_bars_gap(have, step, first, last).codes == ("BARS_GAP",)


def test_gap_scattered_single_missing_bars_are_normal_for_a_thin_name() -> None:
    step = dt.timedelta(minutes=1)
    first = dt.datetime(2026, 11, 30, 14, 30, tzinfo=dt.UTC)
    have = [first + step * i for i in range(20) if i % 3]
    assert check_bars_gap(have, step, first, first + dt.timedelta(minutes=20)).ok
