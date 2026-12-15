"""The P2 subscription list: with no engine asking for anything, the streams would carry only halts, with or without
a real calendar. This subscribes the configured underlyings (`QD_MD_P2_SYMBOLS`) so the tape and the stream checks
have real traffic. Stocks go straight to SIP. OPRA takes no `*` for quotes, so each underlying's near-the-money, nearest
expiry contracts are read from the OPRA chain on the DATA host (never the trading host's contracts route) and
subscribed through `want()`, so engines can evict them later. Nothing here is a calendar."""

from __future__ import annotations

import datetime as dt
from collections.abc import Callable
from typing import Any, Final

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
        # root -> channel -> contract -> the stamp of P2's own want: what to release once a refresh no longer picks it
        self._held: dict[str, dict[str, dict[str, int]]] = {}
        self.last_run_at: dt.datetime | None = None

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
        failed, done = 0, False
        try:
            if self.sip is not None:
                await self.sip.want("quotes", self.symbols)
                await self.sip.want("trades", self.symbols)
            for root in self.symbols:
                if self.opra is None:
                    break
                try:
                    occ = await self.contracts(root)
                except FailClosedError:
                    failed += 1
                    continue
                if occ:
                    await self._refresh(root, occ)
                    self.option_symbols += len(occ)
            done = True
        finally:
            # a pass that stopped part-way refreshed nothing it can vouch for: every root counts as failed, and
            # `last_run_at` stays the end of the last pass that finished
            self.failed_roots = failed if done else len(self.symbols)
            if done:
                self.last_run_at = self._now()

    def view(self) -> dict[str, Any]:
        """What each root holds now (its quote contracts still on the stream, counted; no contract symbol), the roots
        the last pass could not refresh, and when the last pass ended. Served by `GET /streams`."""
        per_root = {r: self._still_held(r) for r in self.symbols}
        return {
            "roots": len(self.symbols),
            "contracts_held": sum(per_root.values()),
            "per_root": per_root,
            "failed_roots": self.failed_roots,
            "last_run_at": self.last_run_at.astimezone(dt.UTC).isoformat() if self.last_run_at else None,
        }

    def _still_held(self, root: str) -> int:
        """P2's quote contracts for `root` that the stream still wants: one an engine's wants evicted (the quote cap)
        is gone even though P2 picked it, and one an engine wanted since is still on the stream."""
        if self.opra is None:
            return 0
        return sum(1 for s in self._held.get(root, {}).get("quotes", {}) if self.opra.stamp("quotes", s) is not None)

    async def _refresh(self, root: str, occ: list[str]) -> None:
        """Want this refresh's contracts, then release the ones the last refresh of this root picked and this one does
        not (the price moved, or the nearest expiry passed). One an engine wanted since is kept: `release` checks the
        stamp. So a root holds at most `per_root` contracts; one that fails or finds nothing keeps its previous ones
        until a refresh of it succeeds."""
        if self.opra is None:
            return
        held: dict[str, dict[str, int]] = {}
        picked = set(occ)
        for channel in ("quotes", "trades"):
            await self.opra.want(channel, occ)
            before = self._held.get(root, {}).get(channel, {})
            gone = {s: t for s, t in before.items() if s not in picked}
            if gone:
                await self.opra.release(channel, gone)
            held[channel] = {s: t for s in occ if (t := self.opra.stamp(channel, s)) is not None}
        self._held[root] = held
