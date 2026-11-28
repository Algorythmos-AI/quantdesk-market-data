"""Corporate-action adjustment (point-in-time splits) and the unrecorded-split check."""

from __future__ import annotations

import datetime as dt

from hypothesis import given
from hypothesis import strategies as st

from quantdesk_market_data.corpactions import SplitFactors, factor_series, suspect_split


def bar(day: str, c: float, v: float = 1000) -> dict[str, object]:
    return {"t": f"{day}T05:00:00Z", "o": c, "h": c, "l": c, "c": c, "v": v, "vw": c}


def test_a_one_for_ten_reverse_split_leaves_no_fake_gap() -> None:
    raw = [bar("2026-11-23", 0.20), bar("2026-11-24", 2.00)]  # the split is effective 2026-11-24
    adj = [bar("2026-11-23", 2.00), bar("2026-11-24", 2.00)]  # alpaca's split-adjusted bars
    f = SplitFactors({"XYZ": factor_series(raw, adj)})
    assert f.factor("XYZ", dt.date(2026, 11, 23)) == 0.1 and f.factor("XYZ", dt.date(2026, 11, 24)) == 1.0
    out = f.adjust_asof("XYZ", raw, dt.date(2026, 11, 24))
    assert [round(float(b["c"]), 6) for b in out] == [2.0, 2.0]
    assert round(float(out[0]["v"]), 6) == 100.0  # volume moves the other way
    assert round(f.adjusted_prev_close("XYZ", dt.date(2026, 11, 23), dt.date(2026, 11, 24), 0.20), 6) == 2.0


def test_an_unknown_symbol_has_factor_one() -> None:
    assert SplitFactors().factor("NONE", dt.date(2026, 1, 1)) == 1.0


def test_rounding_noise_is_snapped_so_the_factor_is_piecewise_constant() -> None:
    raw = [bar(f"2026-11-{d:02d}", 100.0) for d in (23, 24, 25)]
    adj = [bar("2026-11-23", 100.00001), bar("2026-11-24", 100.0), bar("2026-11-25", 99.99999)]
    table = factor_series(raw, adj)
    assert len({f for _, f in table}) == 1


def test_an_unrecorded_two_for_one_split_is_suspect_but_a_news_runner_is_not() -> None:
    quiet = [bar(f"2026-10-{d:02d}", 50.0, 1000) for d in range(1, 29)]
    halved = [*quiet, bar("2026-10-29", 25.0, 1000)]  # price halves on ordinary dollar volume
    assert suspect_split(halved)
    runner = [*quiet, bar("2026-10-29", 100.0, 40000)]  # doubles on a dollar-volume surge: a real move
    assert not suspect_split(runner)
    assert not suspect_split(quiet)
    assert not suspect_split([bar("2026-10-01", 5.0)])


@given(st.floats(min_value=0.01, max_value=500), st.sampled_from([2, 3, 5, 10]))
def test_property_adjusting_to_the_split_day_rebases_prior_prices(price: float, ratio: int) -> None:
    raw = [bar("2026-11-23", price), bar("2026-11-24", price * ratio)]
    adj = [bar("2026-11-23", price * ratio), bar("2026-11-24", price * ratio)]
    f = SplitFactors({"XYZ": factor_series(raw, adj)})
    out = f.adjust_asof("XYZ", raw, dt.date(2026, 11, 24))
    assert abs(float(out[0]["c"]) - price * ratio) < 1e-6 * price * ratio
