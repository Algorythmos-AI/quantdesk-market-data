# Ported from trading-lab-research@96b66c09 src/wt/data/corpactions.py (the brief's corporate_actions.py does not exist at that commit); changes: plain Python instead of pandas and numpy, Alpaca bar dicts, no parquet store.
"""Point-in-time split handling.

The raw daily bars are unadjusted. Alpaca also serves split-adjusted bars, adjusted with every split it knows up to
today. For each symbol-day, f(t) = raw_close(t) / split_adjusted_close(t). It is piecewise constant and changes only
across a split. History seen from day d is then comparable with raw prices on d:

    price_asof_d(t) = raw(t) * f(d) / f(t)          volume_asof_d(t) = raw_volume(t) * f(t) / f(d)

Example: a 1:10 reverse split effective on d, raw close 0.20 the day before and 2.00 on d. Then f(prev) = 0.20 / 2.00
= 0.1 and f(d) = 1, so the prior close as of d = 0.20 * 1 / 0.1 = 2.00. No fake gap.

Splits Alpaca does not know about stay in the data. `suspect_split` flags them so that symbol-day fails closed: a
close-to-close ratio near a common split ratio, WITHOUT the dollar-volume surge a genuine news move brings, is
suspect. That way a real 200% runner is never mistaken for a split.
"""

from __future__ import annotations

import bisect
import datetime as dt
import statistics
from collections.abc import Mapping, Sequence
from typing import Any, Final

COMMON_RATIOS: Final = (1.5, 2, 3, 4, 5, 6, 8, 10, 12, 15, 20, 25, 30, 35, 40, 50, 60, 75, 80, 100, 150, 200, 250)
_NOISE: Final = 1e-4  # relative change in f below this is rounding, not a split
_PRICE_FIELDS: Final = ("o", "h", "l", "c", "vw")


def bar_date(bar: Mapping[str, Any]) -> dt.date:
    """The calendar date of a bar's `t` (an RFC 3339 time, read as written)."""
    return dt.date.fromisoformat(str(bar["t"])[:10])


def factor_series(raw: Sequence[Mapping[str, Any]], adj: Sequence[Mapping[str, Any]]) -> list[tuple[dt.date, float]]:
    """(date, f) for one symbol's raw and split-adjusted daily bars, rounding noise snapped so f is exactly piecewise
    constant. Days present in only one list, or with a non-positive close, are left out."""
    adj_close = {bar_date(b): float(b["c"]) for b in adj}
    pairs = sorted((bar_date(b), float(b["c"]), adj_close[bar_date(b)]) for b in raw if bar_date(b) in adj_close)
    out: list[tuple[dt.date, float]] = []
    for d, c_raw, c_adj in pairs:
        if c_raw <= 0 or c_adj <= 0:
            continue
        f = c_raw / c_adj
        if out and abs(f / out[-1][1] - 1) < _NOISE:
            f = out[-1][1]
        out.append((d, f))
    return out


class SplitFactors:
    """Lookup of f(symbol, date). A symbol missing from the table gets f = 1 (no known split)."""

    def __init__(self, table: Mapping[str, Sequence[tuple[dt.date, float]]] | None = None) -> None:
        self._dates: dict[str, list[dt.date]] = {}
        self._f: dict[str, list[float]] = {}
        for sym, rows in (table or {}).items():
            ordered = sorted(rows)
            self._dates[sym] = [d for d, _ in ordered]
            self._f[sym] = [f for _, f in ordered]

    def symbols(self) -> set[str]:
        return set(self._dates)

    def factor(self, symbol: str, d: dt.date) -> float:
        dates = self._dates.get(symbol)
        if not dates:
            return 1.0
        i = bisect.bisect_right(dates, d) - 1  # last known factor on or before d
        return self._f[symbol][i] if i >= 0 else self._f[symbol][0]

    def adjust_asof(self, symbol: str, hist: Sequence[Mapping[str, Any]], d: dt.date) -> list[dict[str, Any]]:
        """One symbol's raw daily bars rescaled to day d's share basis (prices up by f(d)/f(t), volume down)."""
        fd = self.factor(symbol, d)
        out: list[dict[str, Any]] = []
        for bar in hist:
            k = fd / self.factor(symbol, bar_date(bar))
            row = dict(bar)
            for col in _PRICE_FIELDS:
                if col in row and row[col] is not None:
                    row[col] = float(row[col]) * k
            if "v" in row and row["v"] is not None:
                row["v"] = float(row["v"]) / k
            out.append(row)
        return out

    def adjusted_prev_close(self, symbol: str, prev: dt.date, d: dt.date, raw_prev_close: float) -> float:
        return raw_prev_close * self.factor(symbol, d) / self.factor(symbol, prev)


def suspect_split(
    adj_hist: Sequence[Mapping[str, Any]],
    lookback: int = 250,
    ratio_tol: float = 0.03,
    min_ratio: float = 1.45,
    max_dollar_surge: float = 5.0,
) -> bool:
    """True if the (already split-adjusted) history shows a jump that looks like an unrecorded split: a close-to-close
    ratio within `ratio_tol` of a common split ratio (or its inverse), at least `min_ratio`, on a day whose dollar
    volume is below `max_dollar_surge` x the median of the prior 20 days."""
    h = list(adj_hist)[-(lookback + 1) :]
    if len(h) < 2:
        return False
    c = [float(b["c"]) for b in h]
    dv = [float(b["c"]) * float(b["v"]) for b in h]
    for i in range(1, len(h)):
        if c[i - 1] <= 0 or c[i] <= 0:
            continue
        r = c[i] / c[i - 1]
        big = max(r, 1 / r)
        if big < min_ratio:
            continue
        if min(abs(big / k - 1) for k in COMMON_RATIOS) > ratio_tol:
            continue
        base = statistics.median(dv[max(0, i - 20) : i])
        if base <= 0 or dv[i] / base < max_dollar_surge:
            return True
    return False
