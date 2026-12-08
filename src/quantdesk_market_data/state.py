"""What the service knows right now: the latest quotes and trades from both streams, halt state, stream gaps.

`MarketState` is the stream clients' handler. It is synchronous and does no I/O except handing raw events to the tape
sink, so every rule here is tested by feeding it events.

It runs on the event loop for every stream event, so it does only what the next event needs: a quote (stock or option)
and an option trade are kept as received and parsed on first read (`LatestBook`); only the latest per symbol is ever
read, and the parsers cannot fail on a decoded event. A stock trade is parsed at once, because whether it is a regular
print is halt evidence.
"""

from __future__ import annotations

import datetime as dt
from collections.abc import Callable, Iterator, Mapping
from typing import Any, Protocol, TypeVar

from quantdesk_market_data.halts import HaltBook
from quantdesk_market_data.models import Quote, Trade, quote_from, trade_from
from quantdesk_market_data.quality import BAD_TRADE_CONDITIONS, StreamGap, check_trade


class TapeSink(Protocol):
    def record(self, stream: str, events: list[dict[str, Any]], recv: dt.datetime, size: int = 0) -> None: ...

    def gap(self, stream: str, event: str, at: dt.datetime) -> None: ...


V = TypeVar("V", Quote, Trade)


class LatestBook(Mapping[str, V]):
    """The latest event per symbol, kept raw and parsed by `parse` the first time it is read (then kept parsed)."""

    def __init__(self, parse: Callable[[str, Mapping[str, Any], dt.datetime], V]) -> None:
        self._parse: Callable[[str, Mapping[str, Any], dt.datetime], V] = parse
        self._d: dict[str, V | tuple[Mapping[str, Any], dt.datetime]] = {}

    def put(self, symbol: str, doc: Mapping[str, Any], recv: dt.datetime) -> None:
        self._d[symbol] = (doc, recv)

    def __setitem__(self, symbol: str, value: V) -> None:
        self._d[symbol] = value

    def __getitem__(self, symbol: str) -> V:
        v = self._d[symbol]
        if isinstance(v, tuple):
            v = self._d[symbol] = self._parse(symbol, *v)
        return v

    def __contains__(self, symbol: object) -> bool:
        return symbol in self._d

    def __iter__(self) -> Iterator[str]:
        return iter(self._d)

    def __len__(self) -> int:
        return len(self._d)


class MarketState:
    def __init__(
        self,
        halts: HaltBook | None = None,
        sink: TapeSink | None = None,
        now: Callable[[], dt.datetime] = lambda: dt.datetime.now(dt.UTC),
        on_entitlement_lost: Callable[[], None] | None = None,
    ) -> None:
        self.halts = halts or HaltBook()
        self._sink = sink
        self._now = now
        self._on_lost = on_entitlement_lost
        self.stock_quotes: LatestBook[Quote] = LatestBook(lambda s, d, r: quote_from(s, d, "stock", r))
        self.option_quotes: LatestBook[Quote] = LatestBook(lambda s, d, r: quote_from(s, d, "option", r))
        self.stock_trades: dict[str, Trade] = {}
        self.option_trades: LatestBook[Trade] = LatestBook(lambda s, d, r: trade_from(s, d, "option", r))
        self.gaps: list[StreamGap] = []
        self.up: dict[str, bool] = {"sip": False, "opra": False}
        self.last_gap_end: dict[str, dt.datetime] = {}
        self.dropped_events = 0
        self.tape_errors = 0

    # ---- Handler ----
    def on_up(self, stream: str) -> None:
        self.up[stream] = True
        now = self._now()
        for i in range(len(self.gaps) - 1, -1, -1):
            g = self.gaps[i]
            if g.stream == stream and g.end is None:
                self.gaps[i] = StreamGap(stream, g.start, now)
                self.last_gap_end[stream] = now
                break
        if self._sink:
            self._sink.gap(stream, "up", now)

    def on_down(self, stream: str, reason: str) -> None:
        now = self._now()
        if not any(g.stream == stream and g.end is None for g in self.gaps):
            self.gaps.append(StreamGap(stream, now, None))
            del self.gaps[:-200]
        self.up[stream] = False
        if stream == "sip":
            self.halts.on_disconnect()
        if self._sink:
            self._sink.gap(stream, f"down:{reason}", now)

    def on_subscription(self, stream: str, doc: dict[str, Any]) -> None:
        if stream == "sip":
            self.halts.on_subscription(bool(doc.get("statuses")), bool(doc.get("lulds")), self._now())

    def on_entitlement_lost(self, stream: str) -> None:
        if self._on_lost is not None:
            self._on_lost()

    def on_events(self, stream: str, events: list[dict[str, Any]], recv: dt.datetime, size: int = 0) -> None:
        if self._sink:
            try:
                self._sink.record(stream, events, recv, size=size)
            except Exception:  # noqa: BLE001 — a tape that cannot take an event must never stop the stream
                self.tape_errors += 1
        for e in events:
            try:
                self._apply(stream, e, recv)
            except (KeyError, TypeError, ValueError):
                self.dropped_events += 1  # an event that cannot be read is dropped, never half-applied

    def _apply(self, stream: str, e: dict[str, Any], recv: dt.datetime) -> None:
        t, sym = e.get("T"), e.get("S")
        if not isinstance(sym, str):
            return
        if t == "q":
            (self.stock_quotes if stream == "sip" else self.option_quotes).put(sym, e, recv)
        elif t == "t":
            if stream != "sip":
                self.option_trades.put(sym, e, recv)
                return
            tr = trade_from(sym, e, "stock", recv)
            self.stock_trades[sym] = tr
            if check_trade(tr, recv, BAD_TRADE_CONDITIONS).ok:
                self.halts.on_print(sym, recv)
        elif t == "s" and stream == "sip":
            self.halts.on_status(e, recv)
        elif t == "l" and stream == "sip":
            self.halts.on_luld(e, recv)

    # ---- reads ----
    def quote(self, symbol: str, kind: str) -> Quote | None:
        book = self.stock_quotes if kind == "stock" else self.option_quotes
        return book.get(symbol)

    def stream_gap_since(self, stream: str, ts: dt.datetime) -> bool:
        """True when `ts` (a quote's arrival) is before the end of the stream's latest gap: the quote may predate
        updates that were missed while the stream was down."""
        end = self.last_gap_end.get(stream)
        return end is not None and ts < end

    def gap_summary(self) -> list[dict[str, Any]]:
        return [
            {"stream": g.stream, "start": g.start.isoformat(), "end": g.end.isoformat() if g.end else None}
            for g in self.gaps[-20:]
        ]
