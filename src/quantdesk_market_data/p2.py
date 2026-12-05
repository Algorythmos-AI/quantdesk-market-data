"""The P2 subscription list: while the calendar is degraded no engine asks for anything, so the streams would carry
only halts. This subscribes the configured underlyings (`QD_MD_P2_SYMBOLS`) so the tape and the stream checks have
real traffic. Stocks go straight to SIP. OPRA takes no `*` for quotes, so each underlying's near-the-money, nearest
expiry contracts are read from the OPRA chain on the DATA host (never the trading host's contracts route) and
subscribed through `want()`, so engines can evict them later. Only used while degraded; nothing here is a calendar."""

from __future__ import annotations

import datetime as dt
from collections.abc import Callable
from typing import Final

from quantdesk_core.clock import ET
from quantdesk_core.errors import FailClosedError

from quantdesk_market_data.feeds import OPTION_FEED, STOCK_FEED
from quantdesk_market_data.occ import parse_occ
from quantdesk_market_data.rest import DataRest
from quantdesk_market_data.streams import StreamClient

EXPIRY_DAYS: Final = 7
STRIKE_BAND: Final = 0.05


class P2Subscriber:
    def __init__(
        self,
        symbols: tuple[str, ...],
        per_root: int,
        rest: DataRest,
        sip: StreamClient | None,
        opra: StreamClient | None,
        now: Callable[[], dt.datetime] = lambda: dt.datetime.now(dt.UTC),
    ) -> None:
        self.symbols, self.per_root, self.rest, self.sip, self.opra, self._now = symbols, per_root, rest, sip, opra, now
        self.option_symbols = 0
        self.failed_roots = 0

    async def contracts(self, root: str) -> list[str]:
        q = await self.rest.stock_latest_quote(root, STOCK_FEED)
        spot = q.mid if q.mid is not None else (q.bid or q.ask)
        if spot is None or spot <= 0:
            return []
        today = self._now().astimezone(ET).date()
        params = {
            "expiration_date_gte": today.isoformat(),
            "expiration_date_lte": (today + dt.timedelta(days=EXPIRY_DAYS)).isoformat(),
            "strike_price_gte": round(spot * (1 - STRIKE_BAND), 2),
            "strike_price_lte": round(spot * (1 + STRIKE_BAND), 2),
        }
        doc = await self.rest.option_chain(root, params, OPTION_FEED)
        found = [c for s in doc["snapshots"] if (c := parse_occ(str(s))) is not None and c.root == root]
        found.sort(key=lambda c: (c.expiry, abs(c.strike - spot), c.side))
        return [c.symbol for c in found[: self.per_root]]

    async def run_once(self) -> None:
        """Idempotent: `want` of a symbol already wanted only refreshes its place. A failing root is skipped."""
        if self.sip is not None:
            await self.sip.want("quotes", self.symbols)
            await self.sip.want("trades", self.symbols)
        self.failed_roots = 0
        for root in self.symbols:
            if self.opra is None:
                break
            try:
                occ = await self.contracts(root)
            except FailClosedError:
                self.failed_roots += 1
                continue
            if occ:
                await self.opra.want("quotes", occ)
                await self.opra.want("trades", occ)
                self.option_symbols += len(occ)
