"""Quotes and trades as the service keeps them, parsed from Alpaca's stream and REST shapes.

A blank stays blank: a missing bid or ask is None, never a made-up number. Alpaca's `0` for "no active bid/ask" is
read as None. Times are aware UTC. The raw documents are never altered; the tape records them as received.
"""

from __future__ import annotations

import datetime as dt
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, Literal

from quantdesk_market_data.occ import num, when

Kind = Literal["stock", "option"]
Source = Literal["stream", "rest"]


@dataclass(frozen=True)
class Quote:
    symbol: str
    kind: Kind
    bid: float | None
    ask: float | None
    bid_size: int | None
    ask_size: int | None
    ts: dt.datetime | None  # the exchange's time, aware UTC; None when absent or unreadable
    received_at: dt.datetime  # the host clock when it arrived
    conditions: tuple[str, ...] = ()
    tape: str | None = None
    source: Source = "stream"

    @property
    def mid(self) -> float | None:
        return (self.bid + self.ask) / 2 if self.bid is not None and self.ask is not None else None

    def age_s(self, now: dt.datetime) -> float | None:
        """Seconds from the quote's own time to `now`; negative when it is stamped ahead of `now`."""
        return None if self.ts is None else (now - self.ts).total_seconds()


@dataclass(frozen=True)
class Trade:
    symbol: str
    kind: Kind
    price: float | None
    size: int | None
    ts: dt.datetime | None
    received_at: dt.datetime
    conditions: tuple[str, ...] = ()
    trade_id: int | None = None
    exchange: str | None = None
    tape: str | None = None


def _positive(v: Any) -> float | None:
    f = num(v)
    return f if f is not None and f > 0 else None


def _size(v: Any) -> int | None:
    f = num(v)
    return int(f) if f is not None and f >= 0 else None


def _conditions(v: Any) -> tuple[str, ...]:
    if isinstance(v, str):
        return (v,)
    if isinstance(v, list | tuple):
        return tuple(str(c) for c in v)
    return ()


def quote_from(
    symbol: str, doc: Mapping[str, Any], kind: Kind, received_at: dt.datetime, source: Source = "stream"
) -> Quote:
    """A stream `q` message or a REST latest-quote object (`bp`, `bs`, `ap`, `as`, `c`, `t`, `z`)."""
    return Quote(
        symbol=symbol,
        kind=kind,
        bid=_positive(doc.get("bp")),
        ask=_positive(doc.get("ap")),
        bid_size=_size(doc.get("bs")),
        ask_size=_size(doc.get("as")),
        ts=when(doc.get("t")),
        received_at=received_at,
        conditions=_conditions(doc.get("c")),
        tape=doc["z"] if isinstance(doc.get("z"), str) else None,
        source=source,
    )


def trade_from(symbol: str, doc: Mapping[str, Any], kind: Kind, received_at: dt.datetime) -> Trade:
    tid = doc.get("i")
    return Trade(
        symbol=symbol,
        kind=kind,
        price=num(doc.get("p")),
        size=_size(doc.get("s")),
        ts=when(doc.get("t")),
        received_at=received_at,
        conditions=_conditions(doc.get("c")),
        trade_id=tid if isinstance(tid, int) and not isinstance(tid, bool) else None,
        exchange=doc["x"] if isinstance(doc.get("x"), str) else None,
        tape=doc["z"] if isinstance(doc.get("z"), str) else None,
    )
