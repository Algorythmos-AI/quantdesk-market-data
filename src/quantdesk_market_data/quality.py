# Ported from trading-lab-research@96b66c09 src/wt/data/quality.py and src/wt/options/chain.py (crossed and future quote refusals, #725); changes: results with reason codes, stale, locked, bad-tick and gap checks added, no pandas.
"""Data-quality checks. A failing check means no entries: the API says so in `quality.ok` and the codes.

Quote checks (stocks, options): stale (age over the limit: stocks 2 s, options 5 s), future-dated (stamped more than
`FUTURE_QUOTE_S` ahead of the host clock, #725), no timestamp, not two-sided, crossed (bid above ask), locked (bid
equals ask), and a zero size on a priced side.

Trade checks: no price or size, future-dated, and a bad tick by SIP condition code. The default set of conditions
that are not regular last-sale prints is a starting list (CTA/UTP sale conditions: sold out of sequence, extended
hours out of sequence, derivatively priced, qualified contingent, contingent, average price, cash, next day, seller,
prior reference price, price variation, bunched sold). It is not verified against Alpaca's
`/v2/stocks/meta/conditions/trade` for this account yet; see docs/alpaca-facts.md.

Gaps: missing minute bars longer than a run of `max_run`, and stream gaps (a disconnected interval).
"""

from __future__ import annotations

import datetime as dt
from collections.abc import Collection, Iterable, Sequence
from dataclasses import dataclass
from typing import Final

from quantdesk_core.clock import require_aware

from quantdesk_market_data.models import Quote, Trade
from quantdesk_market_data.occ import FUTURE_QUOTE_S

STOCK_MAX_AGE_S: Final = 2.0
OPTION_MAX_AGE_S: Final = 5.0
BAD_TRADE_CONDITIONS: Final = frozenset("ZU47VWCNRPHG")


@dataclass(frozen=True)
class QualityResult:
    ok: bool
    codes: tuple[str, ...]

    @staticmethod
    def of(codes: Iterable[str]) -> QualityResult:
        c = tuple(dict.fromkeys(codes))
        return QualityResult(not c, c)


def check_quote(q: Quote, now: dt.datetime, max_age_s: float | None = None) -> QualityResult:
    """Every way `q` is unfit to trade on at `now`. Empty codes mean fit."""
    require_aware(now, "now")
    limit = max_age_s if max_age_s is not None else (STOCK_MAX_AGE_S if q.kind == "stock" else OPTION_MAX_AGE_S)
    codes: list[str] = []
    age = q.age_s(now)
    if age is None:
        codes.append("QUOTE_NO_TIME")
    elif age < -FUTURE_QUOTE_S:
        codes.append("QUOTE_FUTURE")
    elif age > limit:
        codes.append("QUOTE_STALE")
    if q.bid is None or q.ask is None:
        codes.append("QUOTE_NOT_TWO_SIDED")
    else:
        if q.bid > q.ask:
            codes.append("QUOTE_CROSSED")
        elif q.bid == q.ask:
            codes.append("QUOTE_LOCKED")
        if not q.bid_size or not q.ask_size:
            codes.append("QUOTE_NO_SIZE")
    return QualityResult.of(codes)


def check_trade(t: Trade, now: dt.datetime, bad_conditions: Collection[str] = BAD_TRADE_CONDITIONS) -> QualityResult:
    """A trade print is a bad tick when it has no usable price or size, is future-dated, or carries a condition code
    that is not a regular last sale."""
    require_aware(now, "now")
    codes: list[str] = []
    if t.price is None or t.price <= 0:
        codes.append("TICK_NO_PRICE")
    if not t.size:
        codes.append("TICK_NO_SIZE")
    if t.ts is None:
        codes.append("TICK_NO_TIME")
    elif (now - t.ts).total_seconds() < -FUTURE_QUOTE_S:
        codes.append("TICK_FUTURE")
    if any(c in bad_conditions for c in t.conditions):
        codes.append("TICK_BAD_CONDITION")
    return QualityResult.of(codes)


def missing_bars(
    starts: Sequence[dt.datetime], step: dt.timedelta, first: dt.datetime, last: dt.datetime
) -> list[dt.datetime]:
    """Bar start times in [first, last) at `step` spacing that are absent from `starts`."""
    have = {require_aware(s).astimezone(dt.UTC) for s in starts}
    out: list[dt.datetime] = []
    t = require_aware(first).astimezone(dt.UTC)
    end = require_aware(last).astimezone(dt.UTC)
    while t < end:
        if t not in have:
            out.append(t)
        t += step
    return out


def longest_run(missing: Sequence[dt.datetime], step: dt.timedelta) -> int:
    """The longest stretch of consecutive missing bars."""
    best = run = 0
    prev: dt.datetime | None = None
    for m in sorted(missing):
        run = run + 1 if prev is not None and m - prev == step else 1
        best = max(best, run)
        prev = m
    return best


def check_bars_gap(
    starts: Sequence[dt.datetime], step: dt.timedelta, first: dt.datetime, last: dt.datetime, max_run: int = 5
) -> QualityResult:
    """BARS_GAP when more than `max_run` consecutive bars are missing. Alpaca writes no bar for a minute with no
    trade, so single gaps are normal for thin names; a long run is what a dropped feed looks like."""
    return QualityResult.of(
        ["BARS_GAP"] if longest_run(missing_bars(starts, step, first, last), step) > max_run else []
    )


@dataclass(frozen=True)
class StreamGap:
    stream: str
    start: dt.datetime
    end: dt.datetime | None  # None while it is still open

    def covers(self, ts: dt.datetime, now: dt.datetime) -> bool:
        return self.start <= ts <= (self.end or now)
