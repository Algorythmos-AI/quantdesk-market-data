"""The service: wiring, the background loops, and the answers the HTTP API gives.

Nothing is served until the entitlement gate has seen SIP and OPRA both answer 200. Streams are not opened before
that either. The API layer (`api.py`) only turns these methods into HTTP.
"""

from __future__ import annotations

import asyncio
import contextlib
import datetime as dt
import json
import logging
import math
import re
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any, Final

from quantdesk_core.clock import ET, CalendarError
from quantdesk_core.contracts import ContractError, assert_lock, contracts_dir
from quantdesk_core.contracts import validate as validate_contract
from quantdesk_core.errors import FailClosedError
from quantdesk_core.ids import parse_intent_id
from quantdesk_core.publish import PublishSecrets

from quantdesk_market_data import SERVICE_NAME, __version__, tape
from quantdesk_market_data.budget import RateBudget
from quantdesk_market_data.calendar_source import CalendarStore
from quantdesk_market_data.calendar_watch import TICK_S as CALENDAR_WATCH_S
from quantdesk_market_data.calendar_watch import CalendarWatch
from quantdesk_market_data.corpactions import SplitFactors, factor_series, suspect_split
from quantdesk_market_data.entitlement import EntitlementGate
from quantdesk_market_data.errors import QuoteNotFound
from quantdesk_market_data.feeds import OPTION_FEED, STOCK_FEED
from quantdesk_market_data.halts import HaltBook, HaltView
from quantdesk_market_data.heartbeat import HealthPublisher
from quantdesk_market_data.ledger import Ledger
from quantdesk_market_data.looplag import LoopLag
from quantdesk_market_data.models import Quote, quote_from
from quantdesk_market_data.occ import is_stock_symbol, num, parse_occ, when
from quantdesk_market_data.offload import append_synced, read_json
from quantdesk_market_data.p2 import P2Subscriber
from quantdesk_market_data.pages import DatedPages, Pages
from quantdesk_market_data.quality import QualityResult, check_bars_gap, check_quote
from quantdesk_market_data.relay import AssetsUnavailable, ContractsUnavailable, Relay, clock_url_of
from quantdesk_market_data.rest import DataRest, DataSecrets
from quantdesk_market_data.settings import Settings
from quantdesk_market_data.state import MarketState
from quantdesk_market_data.streams import StreamClient, opra_client, sip_client
from quantdesk_market_data.tape import TapeRecorder, session_key
from quantdesk_market_data.window import Window, recording_window

STREAM_CLOSE_S: Final = 2.0  # a socket close at stop gets this long, not the websocket client's 10 s

log = logging.getLogger("qd")


def _number(v: str) -> float:
    f = float(v)
    if not math.isfinite(f) or f < 0:
        raise ValueError("a non-negative number")
    return f


def _kind(v: str) -> str:
    if v.lower() not in ("call", "put"):
        raise ValueError("type is call or put")
    return v.lower()


def _symbols(v: str | None) -> list[str]:
    syms = [s.strip().upper() for s in (v or "").split(",") if s.strip()]
    if not syms or len(syms) > 50 or not all(is_stock_symbol(s) for s in syms):
        raise ValueError("1 to 50 stock symbols")
    return syms


def _rfc3339(v: str) -> str:
    try:
        return dt.date.fromisoformat(v).isoformat()
    except ValueError:
        return dt.datetime.fromisoformat(v.replace("Z", "+00:00")).astimezone(dt.UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


# The widest expiry range one chain request may name (`expiration_date_gte` to `_lte`, both days counted from the
# first). The clone asks for a week and P2 for a week; the bound keeps one call to a near-dated, near-the-money page set.
CHAIN_EXPIRY_SPAN_MAX_DAYS: Final = 92
TIMEFRAME_STEP: Final = {"1Min": 1, "5Min": 5, "15Min": 15, "30Min": 30, "1Hour": 60}
ADJUSTMENTS: Final = ("raw", "split", "asof")


CALENDAR_REFRESH_S: Final = 21_600.0  # after a good fetch: every 6 h, so STALE_AFTER (24 h) is four missed refreshes
CALENDAR_RETRY_S: Final = 60.0  # after the first failed fetch
CALENDAR_RETRY_MAX_S: Final = 300.0


def calendar_wait(failures: int) -> float:
    """Seconds until the next calendar fetch, given how many fetches in a row have failed.

    After a success: six hours. After a failure: 60 s, then doubling (120, 240) to a cap of 300 s, so a source that comes
    back is read within a minute at first and within five at worst, and a source that stays down is asked at most 12
    times an hour. The fetch goes to the calendar source on its own client, never to the data host, so it takes no
    token from the REST budget."""
    if failures < 1:
        return CALENDAR_REFRESH_S
    return float(min(CALENDAR_RETRY_MAX_S, CALENDAR_RETRY_S * 2 ** min(failures - 1, 8)))


def _iso(t: dt.datetime | None) -> str | None:
    return t.astimezone(dt.UTC).isoformat() if t is not None else None


def _write_assets_cache(cache: Path, day: str, doc: dict[str, Any]) -> None:
    """Write the day's assets file (atomically) and remove other days'. An unwritable cache only means the next call
    asks again."""
    try:
        cache.parent.mkdir(parents=True, exist_ok=True)
        tmp = cache.with_suffix(".tmp")
        tmp.write_text(json.dumps(doc), encoding="utf-8")
        tmp.replace(cache)
        for old in cache.parent.glob("*.json"):  # one day's files only
            if not old.name.startswith(day):
                old.unlink(missing_ok=True)
    except OSError:
        pass


class Service:
    def __init__(
        self,
        *,
        settings: Settings,
        rest: DataRest,
        budget: RateBudget,
        gate: EntitlementGate,
        calendar: CalendarStore,
        state: MarketState,
        recorder: TapeRecorder,
        sip: StreamClient | None,
        opra: StreamClient | None,
        contracts_sha256: str | None,
        relay: Relay | None = None,
        heartbeat: HealthPublisher | None = None,
        pages: Pages | None = None,
        ledger: Ledger | None = None,
        p2: P2Subscriber | None = None,
        lag: LoopLag | None = None,
        now: Callable[[], dt.datetime] = lambda: dt.datetime.now(dt.UTC),
    ) -> None:
        self.settings, self.rest, self.budget, self.gate = settings, rest, budget, gate
        self.calendar, self.state, self.recorder = calendar, state, recorder
        self.sip, self.opra = sip, opra
        self.contracts_sha256 = contracts_sha256
        self.relay = relay
        self.heartbeat = heartbeat
        self.lag = lag or LoopLag()
        self._pages, self._now = pages, now
        self.ledger, self.p2 = ledger, p2
        self._tasks: list[asyncio.Task[None]] = []
        self._streams_started = False
        self._last_doc: dict[str, Any] | None = None
        self.calendar_watch = CalendarWatch(calendar, pages, now, calendar.cache.with_name("calendar-pages.json"))
        if heartbeat is not None:
            heartbeat.on_result = self._on_heartbeat

    # ---- lifecycle ----
    async def start(self) -> None:
        """Probe the entitlement, load the calendar, and start the loops. Streams open only once it is proven."""
        if not self.calendar.load_cache():
            log.info("calendar cache not usable")
        await self._probe_gate()
        log.info("entitlement probed", extra={"ok": self.gate.ok})
        self.recorder.start_writer()  # full tape buffers are written on the recorder's thread, never on the loop
        await asyncio.to_thread(self.recorder.refresh_drops, self._now())  # drop counts of open sessions, off the loop
        self._tasks = [
            asyncio.create_task(self._entitlement_loop(), name="entitlement"),
            asyncio.create_task(self._calendar_loop(), name="calendar"),
            asyncio.create_task(self._calendar_watch_loop(), name="calendar-watch"),
            asyncio.create_task(self._tape_loop(), name="tape"),
            asyncio.create_task(self._pager_loop(), name="pager"),
            asyncio.create_task(self.lag.run(), name="looplag"),
        ]
        if self.p2 is not None:
            self._tasks.append(asyncio.create_task(self._p2_loop(), name="p2"))
        if self.heartbeat is not None:  # its own task, so a slow or dead api never waits on, or holds up, the data path
            self._tasks.append(asyncio.create_task(self.heartbeat.run(self.heartbeat_doc), name="heartbeat"))
        self._ensure_streams()

    def _ensure_streams(self) -> None:
        if self._streams_started or not self.gate.ok:
            return
        self._streams_started = True
        for c in (self.sip, self.opra):
            if c is not None:
                self._tasks.append(asyncio.create_task(c.run(), name=f"stream-{c.name}"))

    async def stop(self, stop_by: float | None = None) -> None:
        """Stop everything by `stop_by` (monotonic; `__main__` passes its SIGTERM time plus the tape's budget, so the
        socket closes and the tape's last parts share the container's 30 s stop grace). A socket close is given at
        most `STREAM_CLOSE_S`, never the client's own 10 s."""
        by = time.monotonic() + tape.STOP_BUDGET_S if stop_by is None else stop_by
        for c in (self.sip, self.opra):
            if c is not None:
                left = max(0.0, min(STREAM_CLOSE_S, by - tape.CLOSE_WRITE_S - time.monotonic()))
                with contextlib.suppress(TimeoutError, Exception):
                    await asyncio.wait_for(c.stop(), timeout=left)
        for t in self._tasks:
            t.cancel()
        for t in self._tasks:
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await t
        # held parts are written whatever the retry time, by the deadline; what cannot be is counted
        self.recorder.close(stop_by=by)
        if self.ledger is not None:
            await asyncio.to_thread(self.ledger.close, by)  # within the same stop budget as the tape
        await self.rest.aclose()
        await self.calendar.aclose()
        if self.relay is not None:
            await self.relay.aclose()
        if self.heartbeat is not None:
            await self.heartbeat.aclose()

    @staticmethod
    def _failed(loop: str, e: Exception) -> None:
        """One bad iteration is logged (the class name only) and the loop goes on: a dead loop is a frozen service."""
        log.error("background loop iteration failed", extra={"loop": loop, "exc": e.__class__.__name__})

    async def _pager_loop(self) -> None:
        """Every 5 s, ask the pager whether a priority-5 page was lost; the gate closes if so (DatedPages.on_lost)."""
        check = getattr(self._pages, "check", None)
        while check is not None:
            await asyncio.sleep(5.0)
            try:
                check()
            except Exception as e:  # noqa: BLE001
                self._failed("pager", e)

    async def _probe_gate(self) -> bool:
        ok = await self.gate.probe()
        if self.ledger is not None:
            g = self.gate
            self.ledger.add("ent", sip=g.sip.status or 0 if g.sip else 0, opra=g.opra.status or 0 if g.opra else 0)
        return ok

    async def _p2_loop(self) -> None:
        """Keep the configured P2 symbols subscribed (hourly refresh of the option contracts), with or without a real
        calendar: a real calendar does not make an engine ask for data, so ending it there left the tape with no P2
        roots (2026-12-14). Engines' own wants share the stream and can evict these (least recently wanted)."""
        while True:
            wait = 60.0
            if self.p2 is not None and self.gate.ok:
                try:
                    await self.p2.run_once()
                    wait = 3600.0 if self.p2.failed_roots == 0 else 300.0
                except Exception as e:  # noqa: BLE001
                    self._failed("p2", e)
            await asyncio.sleep(wait)

    async def _entitlement_loop(self) -> None:
        while True:
            await asyncio.sleep(60.0 if not self.gate.ok else self.settings.entitlement_recheck_s)
            try:
                await self._probe_gate()
                self._ensure_streams()
            except Exception as e:  # noqa: BLE001
                self._failed("entitlement", e)

    async def _calendar_loop(self) -> None:
        """Refresh the calendar every six hours; after a failed fetch, retry on `calendar_wait`'s short cadence. No data is
        served without a calendar (`require_serving`), so the retry is what brings the service back."""
        failures = 0
        while True:
            ok = False
            try:
                ok = await self.calendar.refresh()
            except Exception as e:  # noqa: BLE001
                self._failed("calendar", e)
            failures = 0 if ok else failures + 1
            await asyncio.sleep(calendar_wait(failures))

    async def _calendar_watch_loop(self) -> None:
        """Every 30 s: page a held calendar that went stale or uncovered, and the 09:00 check (calendar_watch.py).
        It only pages: nothing here stops a stream or a route."""
        while True:
            await asyncio.sleep(CALENDAR_WATCH_S)
            try:
                self.calendar_watch.tick()
            except Exception as e:  # noqa: BLE001
                self._failed("calendar-watch", e)

    async def _tape_loop(self) -> None:
        while True:
            await asyncio.sleep(30.0)
            try:
                await asyncio.to_thread(self.recorder.flush)
                await asyncio.to_thread(self.recorder.seal_due, self._now())
                await asyncio.to_thread(self.recorder.refresh_drops, self._now())
            except Exception as e:  # noqa: BLE001
                self._failed("tape", e)

    # ---- gates ----
    @property
    def calendar_degraded(self) -> bool:
        """True while there is no validated broker calendar. Nothing replaces it: no weekday guess, no bundled one."""
        return self.calendar.calendar is None

    def window(self, day: dt.date | None = None) -> Window | None:
        """The recording window for a New York date: the real calendar's, or the fixed one while degraded."""
        d = day or self._now().astimezone(ET).date()
        return recording_window(d, self.calendar.calendar)

    def require_serving(self) -> None:
        """Every engine-facing data route starts here: entitlement proven AND a real calendar loaded. In calendar:
        degraded the service runs (streams, tape, probes, heartbeat) but serves no data."""
        self.gate.require()
        if self.calendar_degraded:
            raise CalendarError("CALENDAR_UNAVAILABLE", self.calendar.last_error or "no calendar loaded")

    def heartbeat_doc(self) -> dict[str, Any]:
        self._last_doc = self.health()
        return self._last_doc

    def _on_heartbeat(self, ok: bool, code: str) -> None:
        if self.ledger is None or self._last_doc is None:
            return
        w = self.window()
        now = self._now()
        self.ledger.add(
            "hb",
            ok=ok,
            code=code,
            cal="degraded" if self.calendar_degraded else "ok",
            iw=int(w is not None and w.contains(now)),
            wm=0 if w is None else w.minutes,
            st=self._last_doc["status"],
            c={k["name"]: k["status"] for k in self._last_doc["checks"]},
            lag={**self.lag.snapshot(), "tick_max_ms": self.lag.take_tick_max_ms()},
            ldrop=self.ledger.dropped_on(now.astimezone(ET).date()),  # rows of this NY day lost to a full queue
            tape={
                "pending": self.recorder.pending_rows(),
                "inline": self.recorder.inline_flushes,
                "behind": self.recorder.behind,
                "errors": self.recorder.writer_errors,
                "enc_failures": self.recorder.encoder_failures,
                "held": self.recorder.held_rows(),
                "write_dropped": self.recorder.write_dropped,
                "late_dropped": self.recorder.late_dropped,
                "stop_dropped": self.recorder.stop_dropped,
                "disk_dropped": self.recorder.disk_dropped,
                "backlog_dropped": self.recorder.backlog_dropped,
                # headroom: the buffer's highest charge since the last row, in % of its bound; the rows offered to the
                # tape and written, and the writer's busy ms, all since start (p2-report takes the rates between rows)
                "peak_pct": round(100 * self.recorder.take_peak() / self.recorder.max_buffer_bytes, 1),
                "rows_in": self.recorder.rows_in,
                "rows_out": self.recorder.rows_recorded,
                "busy_ms": round(1000 * self.recorder.writer_busy_s),
            },
        )

    # ---- halts ----
    def _halt_json(self, v: HaltView) -> dict[str, Any]:
        mw = self.state.halts.market_wide()
        return {
            "symbol": v.symbol,
            "state": v.state,
            "code": v.code,
            "reason": v.reason,
            "since": _iso(v.since),
            "quote_only": v.quote_only,
            "why_unknown": v.why_unknown,
            "luld": None
            if v.luld is None
            else {
                "up": v.luld.get("up"),
                "down": v.luld.get("down"),
                "indicator": v.luld.get("indicator"),
                "at": _iso(v.luld.get("at")),
            },
            "market_wide": {"halted": mw["halted"], "level": mw["level"], "at": _iso(mw["at"])},
            "covered": self.state.halts.covered,
        }

    def halt(self, symbol: str) -> dict[str, Any]:
        self.require_serving()
        if not is_stock_symbol(symbol):
            raise ValueError("not a stock symbol")
        v = self.state.halts.view(symbol, self._now())
        doc = self._halt_json(v)
        # The options clone's shape, as extra fields: `halted` is true for halted AND unknown (it cannot be proven
        # trading); `halted_at` is the halt message's time while halted; `resumed_at` the resume's time while trading.
        doc["halted"] = v.state != "trading"
        doc["halted_at"] = _iso(v.since) if v.state == "halted" else None
        doc["resumed_at"] = _iso(v.since) if v.state == "trading" and v.code else None
        return doc

    # ---- quotes ----
    def _quote_json(
        self, q: Quote, now: dt.datetime, feed: str, extra_codes: list[str], halt: dict[str, Any]
    ) -> dict[str, Any]:
        res = check_quote(q, now)
        codes = list(res.codes) + extra_codes
        if q.source == "stream" and self.state.stream_gap_since("sip" if q.kind == "stock" else "opra", q.received_at):
            codes.append("STREAM_GAP")
        quality = QualityResult.of(codes)
        age = q.age_s(now)
        usable = quality.ok and halt["state"] == "trading" and not halt["market_wide"]["halted"]
        return {
            "bp": q.bid,  # the options clone's names for the same numbers
            "ap": q.ask,
            "t": _iso(q.ts),
            "symbol": q.symbol,
            "feed": feed,
            "source": q.source,
            "bid": q.bid,
            "ask": q.ask,
            "bid_size": q.bid_size,
            "ask_size": q.ask_size,
            "mid": q.mid,
            "ts": _iso(q.ts),
            "received_at": _iso(q.received_at),
            "age_s": None if age is None else round(age, 3),
            "conditions": list(q.conditions),
            "quality": {"ok": quality.ok, "codes": list(quality.codes)},
            "halt": halt,
            "usable": usable,
            "served_at": _iso(now),
        }

    async def stock_quote(self, symbol: str) -> dict[str, Any]:
        self.require_serving()
        if not is_stock_symbol(symbol):
            raise ValueError("not a stock symbol")
        if self.sip is not None:
            await self.sip.want("quotes", [symbol])
            await self.sip.want("trades", [symbol])
        q = self.state.quote(symbol, "stock") if self.state.up.get("sip") else None
        if q is None:
            q = await self.rest.stock_latest_quote(symbol, STOCK_FEED)
        now = self._now()
        return self._quote_json(q, now, STOCK_FEED, [], self._halt_json(self.state.halts.view(symbol, now)))

    async def option_quote(self, occ: str) -> dict[str, Any]:
        self.require_serving()
        c = parse_occ(occ)
        if c is None:
            raise ValueError("not a standard OCC symbol")
        if self.opra is not None:
            await self.opra.want("quotes", [occ])
        q = self.state.quote(occ, "option") if self.state.up.get("opra") else None
        if q is None:
            q = (await self.rest.option_latest_quotes([occ], OPTION_FEED)).get(occ)
        now = self._now()
        halt = self._halt_json(
            self.state.halts.view(c.root, now)
        )  # an option cannot trade while its underlying is halted
        if q is None:
            raise QuoteNotFound("QUOTE_NOT_FOUND", "the feed has no quote for that contract")
        doc = self._quote_json(q, now, OPTION_FEED, [], halt)
        doc["snapshots"] = {  # Alpaca's snapshot shape, latestQuote only (no greeks here: use /option/chain for those)
            occ: {
                "latestQuote": {
                    "bp": q.bid,
                    "ap": q.ask,
                    "bs": q.bid_size,
                    "as": q.ask_size,
                    "t": _iso(q.ts),
                    "c": "".join(q.conditions),
                }
            }
        }
        return doc

    # ---- passthroughs for the engines (raw Alpaca bodies, every request through the same guard and budget) ----
    async def option_chain(
        self,
        root: str,
        expiry: str | None,
        strike_min: str | None,
        strike_max: str | None,
        kind: str | None,
        page_token: str | None,
        expiry_gte: str | None = None,
        expiry_lte: str | None = None,
    ) -> dict[str, Any]:
        """One chain page. `expiry` names one expiry; `expiry_gte` and `expiry_lte` name a range (both or neither, at
        most CHAIN_EXPIRY_SPAN_MAX_DAYS apart). Both forms at once is a 400: neither can be chosen for the caller."""
        self.require_serving()
        if not is_stock_symbol(root):
            raise ValueError("not an underlying symbol")
        p: dict[str, Any] = {}
        if expiry and (expiry_gte or expiry_lte):
            raise ValueError("name one expiry or an expiry range, not both")
        if expiry:
            p["expiration_date"] = dt.date.fromisoformat(expiry).isoformat()
        if expiry_gte or expiry_lte:
            if not (expiry_gte and expiry_lte):
                raise ValueError("an expiry range names both expiration_date_gte and expiration_date_lte")
            lo, hi = dt.date.fromisoformat(expiry_gte), dt.date.fromisoformat(expiry_lte)
            if lo > hi:
                raise ValueError("expiration_date_gte is after expiration_date_lte")
            if (hi - lo).days > CHAIN_EXPIRY_SPAN_MAX_DAYS:
                raise ValueError(f"an expiry range spans at most {CHAIN_EXPIRY_SPAN_MAX_DAYS} days")
            p["expiration_date_gte"], p["expiration_date_lte"] = lo.isoformat(), hi.isoformat()
        if strike_min:
            p["strike_price_gte"] = _number(strike_min)
        if strike_max:
            p["strike_price_lte"] = _number(strike_max)
        if kind:
            p["type"] = _kind(kind)
        if page_token:
            p["page_token"] = page_token
        doc = await self.rest.option_chain(root, p, OPTION_FEED)
        now, failing = self._now(), {}
        for occ, snap in doc["snapshots"].items():
            lq = snap.get("latestQuote") if isinstance(snap, dict) else None
            q = quote_from(occ, lq if isinstance(lq, dict) else {}, "option", now, "rest")
            codes = check_quote(q, now).codes
            if codes:
                failing[occ] = list(codes)
        return {**doc, "feed": OPTION_FEED, "quality_failures": failing}

    async def option_contracts(
        self,
        root: str,
        expiry: str | None,
        expiry_gte: str | None,
        expiry_lte: str | None,
        kind: str | None,
        strike_gte: str | None,
        strike_lte: str | None,
        last: str | None,
    ) -> dict[str, Any]:
        self.require_serving()
        if not is_stock_symbol(root):
            raise ValueError("not an underlying symbol")
        if self.relay is None:
            raise ContractsUnavailable("CONTRACTS_UNAVAILABLE", "no contracts relay is configured")
        p: dict[str, Any] = {"limit": "10000"}
        lo, hi = expiry_gte or expiry, expiry_lte or expiry
        if lo:
            p["expiration_date_gte"] = dt.date.fromisoformat(lo).isoformat()
        if hi:
            p["expiration_date_lte"] = dt.date.fromisoformat(hi).isoformat()
        if kind:
            p["type"] = _kind(kind)
        if strike_gte:
            p["strike_price_gte"] = _number(strike_gte)
        if strike_lte:
            p["strike_price_lte"] = _number(strike_lte)
        last_d = dt.date.fromisoformat(last) if last else None
        rows = await self.relay.contracts(root, p)
        oi: dict[str, float] = {}
        for r in rows:
            sym, n = r.get("symbol"), num(r.get("open_interest"))
            if not isinstance(sym, str) or parse_occ(sym) is None or n is None:
                continue
            od = when(f"{r.get('open_interest_date')}T00:00:00Z") if r.get("open_interest_date") else None
            if last_d is not None and od is not None and od.date() > last_d:
                continue  # an open-interest figure dated after `last` is not the one asked about
            oi[sym] = n
        return {"root": root, "contracts": rows, "open_interest": oi, "next_page_token": None}

    async def assets(
        self, status: str | None, asset_class: str | None, exchange: str | None, tradable: str | None
    ) -> dict[str, Any]:
        """The listed-stock universe, from execution's relay of `/v2/assets`, cached under /data for the New York day."""
        self.require_serving()
        st, ac = status or "active", asset_class or "us_equity"
        if st not in ("active", "inactive") or ac not in ("us_equity", "us_option", "crypto"):
            raise ValueError("status is active or inactive; asset_class is us_equity, us_option or crypto")
        if exchange is not None and not re.fullmatch(r"[A-Z]{2,10}", exchange.upper()):
            raise ValueError("exchange is letters only")
        if tradable is not None and tradable.lower() not in ("true", "false"):
            raise ValueError("tradable is true or false")
        ex = exchange.upper() if exchange else None
        now = self._now()
        day = now.astimezone(ET).date().isoformat()
        cache = self.settings.assets_root / f"{day}-{st}-{ac}-{ex or 'all'}.json"
        rows: list[dict[str, Any]] | None = None
        try:  # the file is the whole listed universe: read and parsed off the event loop
            rows = (await read_json(cache))["assets"]
            cached = True
        except (OSError, ValueError, KeyError, TypeError):
            cached = False
        if rows is None:
            if self.relay is None:
                raise AssetsUnavailable("ASSETS_UNAVAILABLE", "no assets relay is configured")
            p = {"status": st, "asset_class": ac, **({"exchange": ex} if ex else {})}
            rows = await self.relay.assets(p)
            await asyncio.to_thread(_write_assets_cache, cache, day, {"fetched_at": _iso(now), "assets": rows})
        if tradable is not None:
            want = tradable.lower() == "true"
            rows = [r for r in rows if bool(r.get("tradable")) is want]
        return {"assets": rows, "count": len(rows), "session_day": day, "cached": cached, "as_of": _iso(now)}

    async def snapshots(self, symbols: str | None) -> dict[str, Any]:
        self.require_serving()
        syms = [s.strip().upper() for s in (symbols or "").split(",") if s.strip()]
        if not syms or len(syms) > 200 or not all(is_stock_symbol(s) for s in syms):
            raise ValueError("1 to 200 stock symbols")
        return await self.rest.stock_snapshots(syms, STOCK_FEED)

    async def corporate_actions(
        self, symbols: str | None, start: str | None, end: str | None, page_token: str | None
    ) -> dict[str, Any]:
        self.require_serving()
        syms = _symbols(symbols)
        p: dict[str, Any] = {"symbols": ",".join(syms), "limit": 1000}
        if start:
            p["start"] = dt.date.fromisoformat(start).isoformat()
        if end:
            p["end"] = dt.date.fromisoformat(end).isoformat()
        if page_token:
            p["page_token"] = page_token
        return await self.rest.corporate_actions(p)

    async def news(
        self, symbols: str | None, start: str | None, end: str | None, limit: str | None, page_token: str | None
    ) -> dict[str, Any]:
        """Headlines are RESTRICTED-class: for engines only, never into a page, a log line, the tape or the console."""
        self.require_serving()
        p: dict[str, Any] = {"symbols": ",".join(_symbols(symbols)), "include_content": "false", "sort": "asc"}
        n = int(limit) if limit else 50
        if not 1 <= n <= 50:
            raise ValueError("limit is 1 to 50")
        p["limit"] = n
        if start:
            p["start"] = _rfc3339(start)
        if end:
            p["end"] = _rfc3339(end)
        if page_token:
            p["page_token"] = page_token
        return await self.rest.news(p)

    # ---- arrival marks (TCA) ----
    async def arrival(self, intent_id: str, symbol: str | None, occ: str | None) -> dict[str, Any]:
        """Snapshot the current quote for an order arriving and append `{intent_id, bid, ask, ts}` to
        arrivals/<engine>/<date>.jsonl (engine and date from the intent id). The row is written whatever the quote's
        quality; the answer carries the quality so the caller can see it."""
        engine, day, _ = parse_intent_id(intent_id)  # raises a FailClosedError subclass for a malformed id
        if (symbol is None) == (occ is None):
            raise ValueError("exactly one of symbol or occ")
        q = await (self.stock_quote(symbol) if symbol is not None else self.option_quote(occ or ""))
        row = {"intent_id": intent_id, "bid": q["bid"], "ask": q["ask"], "ts": q["ts"]}
        path = self.settings.arrivals_root / engine / f"{day.isoformat()}.jsonl"
        await append_synced(path, json.dumps(row, separators=(",", ":")) + "\n")  # the fsync waits off the loop
        return {**row, "quality": q["quality"], "usable": q["usable"], "served_at": q["served_at"]}

    # ---- bars ----
    async def bars_multi(
        self, symbols: str, timeframe: str, start: str, end: str, adjustment: str = "raw"
    ) -> dict[str, Any]:
        """Bars for up to 200 symbols in the options clone's shape: `{"bars": {SYM: [...]}, "next_page_token": null}`
        (every page is read here, so the token is always null)."""
        self.require_serving()
        syms = [s.strip().upper() for s in symbols.split(",") if s.strip()]
        if not syms or len(syms) > 200 or not all(is_stock_symbol(s) for s in syms):
            raise ValueError("1 to 200 stock symbols")
        if adjustment not in ("raw", "split"):
            raise ValueError("adjustment is raw or split here")
        if timeframe != "1Day" and timeframe not in TIMEFRAME_STEP:
            raise ValueError("timeframe is 1Min, 5Min, 15Min, 30Min, 1Hour or 1Day")
        bars = await self.rest.stock_bars(syms, timeframe, start, end, adjustment, STOCK_FEED)
        per: dict[str, dict[str, Any]] = {}
        notes: list[str] = []
        for sym in syms:
            rows = bars.get(sym, [])
            c: list[str] = []
            if timeframe == "1Day":
                if suspect_split(rows):
                    c.append("SPLIT_SUSPECT")
            else:
                c += self._gap_codes(rows, TIMEFRAME_STEP[timeframe], notes)
            q = QualityResult.of(c)
            per[sym] = {"ok": q.ok, "codes": list(q.codes)}
        codes = list(dict.fromkeys(c for v in per.values() for c in v["codes"]))
        return {
            "bars": bars,
            "next_page_token": None,
            "feed": STOCK_FEED,
            "adjustment": adjustment,
            "quality": {"ok": not codes, "codes": codes, "symbols": per},
            "notes": list(dict.fromkeys(notes)),
            "served_at": _iso(self._now()),
        }

    async def bars(
        self, symbol: str, timeframe: str, start: str, end: str, adjustment: str = "split", asof: str | None = None
    ) -> dict[str, Any]:
        self.require_serving()
        if not is_stock_symbol(symbol):
            raise ValueError("not a stock symbol")
        if adjustment not in ADJUSTMENTS:
            raise ValueError("adjustment is raw, split or asof")
        if timeframe != "1Day" and timeframe not in TIMEFRAME_STEP:
            raise ValueError("timeframe is 1Min, 5Min, 15Min, 30Min, 1Hour or 1Day")
        codes: list[str] = []
        notes: list[str] = []
        if adjustment == "asof":
            if timeframe != "1Day" or asof is None:
                raise ValueError("asof needs timeframe 1Day and an asof date")
            d = dt.date.fromisoformat(asof)
            raw = (await self.rest.stock_bars([symbol], timeframe, start, end, "raw", STOCK_FEED))[symbol]
            adj = (await self.rest.stock_bars([symbol], timeframe, start, end, "split", STOCK_FEED))[symbol]
            factors = SplitFactors({symbol: factor_series(raw, adj)})
            bars = factors.adjust_asof(symbol, raw, d)
        else:
            bars = (await self.rest.stock_bars([symbol], timeframe, start, end, adjustment, STOCK_FEED))[symbol]
        if timeframe == "1Day" and suspect_split(bars):
            codes.append("SPLIT_SUSPECT")
        if timeframe != "1Day":
            codes += self._gap_codes(bars, TIMEFRAME_STEP[timeframe], notes)
        quality = QualityResult.of(codes)
        return {
            "symbol": symbol,
            "timeframe": timeframe,
            "adjustment": adjustment,
            "asof": asof,
            "feed": STOCK_FEED,
            "bars": bars,
            "quality": {"ok": quality.ok, "codes": list(quality.codes)},
            "notes": notes,
            "served_at": _iso(self._now()),
        }

    def _gap_codes(self, bars: list[dict[str, Any]], step_min: int, notes: list[str]) -> list[str]:
        cal = self.calendar.calendar
        if cal is None or not bars:
            notes.append("GAP_CHECK_SKIPPED_NO_CALENDAR" if cal is None else "GAP_CHECK_SKIPPED_NO_BARS")
            return ["BARS_GAP_UNCHECKED"] if cal is None else []  # unchecked is not clean
        step = dt.timedelta(minutes=step_min)
        starts = [dt.datetime.fromisoformat(str(b["t"]).replace("Z", "+00:00")) for b in bars]
        codes: list[str] = []
        for day in sorted({s.astimezone(ET).date() for s in starts}):
            try:
                sess = cal.session_for(day)
            except CalendarError:
                notes.append("GAP_CHECK_SKIPPED_DAY_NOT_COVERED")
                if "BARS_GAP_UNCHECKED" not in codes:
                    codes.append("BARS_GAP_UNCHECKED")
                continue
            if sess is None:
                continue
            day_starts = [s for s in starts if s.astimezone(ET).date() == day]
            first = max(sess.open, min(day_starts).astimezone(ET))
            last = min(sess.close, max(day_starts).astimezone(ET) + step)
            if check_bars_gap(day_starts, step, first, last).codes:
                codes.append("BARS_GAP")
                break
        return codes

    # ---- calendar / entitlement / budget ----
    async def calendar_view(self, start: dt.date | None, end: dt.date | None) -> dict[str, Any]:
        self.require_serving()
        today = self._now().astimezone(ET).date()
        s, e = start or today, end or today + dt.timedelta(days=14)
        doc = self.calendar.view(s, e)
        now = self._now()
        age = self.calendar.age_s(now)
        codes = self.calendar.problems(now)
        if codes and self.calendar.last_error and self.calendar.last_error not in codes:
            codes.append(self.calendar.last_error[:32])  # why the refreshes are failing, while it matters
        doc["age_s"] = None if age is None else round(age, 3)
        doc["quality"] = {"ok": not codes, "codes": codes}
        # The options clone's shape, as extra fields: `days` are core's Calendar rows ({date, open "HH:MM", close
        # "HH:MM"}) for exactly [start, end]; `broker_time` is the broker's own clock when the relay supplies it.
        doc["days"] = [
            {"date": x["date"], "open": x["open"][11:16], "close": x["close"][11:16]} for x in doc["sessions"]
        ]
        doc["start"], doc["end"] = s.isoformat(), e.isoformat()
        doc["as_of"] = _iso(self._now())
        bt = await self.relay.broker_time() if self.relay is not None else None
        doc["broker_time"] = _iso(bt)
        return doc

    def entitlement(self) -> dict[str, Any]:
        return self.gate.as_json()

    def streams_view(self) -> dict[str, Any]:
        """The streams' subscription counts and P2's holdings: counts, times and the configured P2 roots; no contract
        symbol, no price. Always answered."""
        return {
            "sip": self.sip.status() if self.sip is not None else None,
            "opra": self.opra.status() if self.opra is not None else None,
            "p2": self.p2.view() if self.p2 is not None else None,
            "served_at": _iso(self._now()),
        }

    def budget_view(self) -> dict[str, Any]:
        s = self.budget.snapshot()
        s["last_rate_headers"] = dict(self.rest.last_rate_headers)
        s["requests_sent"] = self.rest.requests_sent
        s["forbidden_by_route"] = dict(self.rest.forbidden_by_route)
        return s

    # ---- health (contract: health.schema.json) ----
    def health(self) -> dict[str, Any]:
        now = self._now()
        ts = _iso(now)
        assert ts is not None
        checks: list[dict[str, Any]] = []

        def add(name: str, status: str, code: str | None) -> None:
            checks.append({"name": name, "status": status, "code": code, "observed_at": ts})

        why = "PAGE_LOST" if self.gate.page_lost_active else "ENTITLEMENT_NOT_VERIFIED"
        add("entitlement", "ok" if self.gate.ok else "down", None if self.gate.ok else why)
        for c in (self.sip, self.opra):
            if c is not None:
                up = self.state.up.get(c.name, False)
                add(f"stream_{c.name}", "ok" if up else "down", None if up else (c.last_error or "STREAM_NOT_UP")[:32])
        add(
            "halts",
            "ok" if self.state.halts.covered else "degraded",
            None if self.state.halts.covered else "HALT_FEED_NOT_COVERED",
        )
        add(
            "budget",
            "ok" if self.budget.halvings == 0 else "degraded",
            None if self.budget.halvings == 0 else "BUDGET_HALVED",
        )
        if self.calendar_degraded:
            add("calendar", "down", (self.calendar.last_error or "CALENDAR_UNAVAILABLE")[:32])
        else:  # a held calendar: not covering the days ahead is down, only old is degraded (#46)
            cal_codes = self.calendar.problems(now)
            if "CALENDAR_NOT_COVERED" in cal_codes:
                add("calendar", "down", "CALENDAR_NOT_COVERED")
            elif cal_codes:
                add("calendar", "degraded", cal_codes[0])
            else:
                add("calendar", "ok", None)
        if self.calendar_degraded:  # the tape's window is the fixed one: say so
            add("recording_window", "degraded", "FIXED_WINDOW_0400_2000")
        tape_bad = self.recorder.stopped_for_disk or self.recorder.last_error is not None
        # rows dropped from the current session or one not sealed yet: that session's tape is not complete
        dropped = self.recorder.open_dropped(session_key(now)) > 0
        add(
            "tape",
            "down" if tape_bad else "degraded" if dropped else "ok",
            ("TAPE_DISK_LOW" if self.recorder.stopped_for_disk else "TAPE_WRITE_FAILED")
            if tape_bad
            else "TAPE_ROWS_DROPPED"
            if dropped
            else None,
        )
        # an encoder process failed this session, or is waiting out a failure: parts are encoded on a thread of this
        # process instead, at a fraction of the capacity (no row is lost to it, but the bound comes sooner)
        enc_bad = session_key(now) in self.recorder.encoder_failed_sessions or self.recorder.encoders_down() > 0
        add("tape_encoders", "degraded" if enc_bad else "ok", "TAPE_ENCODER_FAILED" if enc_bad else None)
        # the tape's buffer reached half its bound (no row lost yet, but a burst twice as large would be): paged, and
        # degraded until the buffer is back under a tenth of it (tape.HEADROOM_PAGE, HEADROOM_CLEAR)
        low = self.recorder.headroom_low
        add("tape_headroom", "degraded" if low else "ok", "TAPE_HEADROOM_LOW" if low else None)
        # Last, so a reader that shows the first check that is not ok never puts a route ahead of the tape. A route
        # the desk can do without is degraded, never down, from its 403 until its next 200.
        for cls in sorted(self.rest.routes_forbidden):
            add(f"route_{cls}", "degraded", "DATA_ROUTE_FORBIDDEN_403")
        rank = {"ok": 0, "degraded": 1, "down": 2}
        # A calendar check that is not ok (none held, stale, not covering the days ahead) makes the service `degraded`
        # at most, never `down`: it still streams, records and reports, so neither the image HEALTHCHECK nor the live
        # job ever restarts or fails it over a calendar. Any other check that is down makes the service down.
        worst = max((c["status"] for c in checks if c["name"] != "calendar"), key=lambda s: rank[s])
        if any(c["name"] == "calendar" and c["status"] != "ok" for c in checks):
            worst = max(worst, "degraded", key=lambda s: rank[s])
        doc: dict[str, Any] = {
            "schema": "quantdesk/health@1",
            "service": SERVICE_NAME,
            "version": __version__,
            "contracts_sha256": self.contracts_sha256,
            "status": worst,
            "checks": checks,
            "ts": ts,
        }
        validate_contract("health", doc)
        return doc


def vendored_contracts_dir() -> Path:
    """This repo's own vendored contracts: `_contracts` in the installed wheel, or `contracts/` in a checkout."""
    here = Path(__file__).resolve().parent
    for candidate in (here / "_contracts", here.parent.parent / "contracts"):
        if (candidate / "contracts.lock.json").is_file():
            return candidate
    raise ContractError("CONTRACT_MISMATCH", "vendored contracts not found")


def build(settings: Settings, secrets_dir: Path, pages: Pages | None) -> Service:
    """Production wiring. Credentials are read from files only; contract drift refuses to start."""
    digest = assert_lock(vendored_contracts_dir())
    if digest != assert_lock(contracts_dir()):
        raise ContractError("CONTRACT_MISMATCH", "vendored contracts differ from the pinned core's")
    secrets = DataSecrets.load(secrets_dir)
    budget = RateBudget(settings.budget_per_min, pages=pages)
    holder: dict[str, EntitlementGate] = {}
    ledger = Ledger(settings.p2_root, background=True)  # written off the loop: see ledger.py
    rest = DataRest(
        secrets.qd_data_key_id,
        secrets.qd_data_secret_key,
        budget,
        pages=pages,
        on_forbidden=lambda: holder["gate"].lost(),  # noqa: PLW0108 — the gate does not exist yet
        on_rate_limited=lambda: ledger.add("429"),
    )
    gate = EntitlementGate(rest, pages)
    holder["gate"] = gate
    if isinstance(pages, DatedPages):
        pages.on_lost = gate.page_lost  # a lost priority-5 page closes the gate: nothing is served
    calendar = CalendarStore(
        settings.calendar_cache, settings.calendar_url, internal_hosts=settings.calendar_internal_hosts
    )
    recorder = TapeRecorder(
        settings.tape_root,
        pages=pages,
        calendar_degraded=lambda: calendar.calendar is None,
        encoders=settings.tape_encoders,
    )
    state = MarketState(sink=recorder, on_entitlement_lost=gate.lost)
    sip = sip_client(secrets.qd_data_key_id, secrets.qd_data_secret_key, state, pages)
    opra = opra_client(secrets.qd_data_key_id, secrets.qd_data_secret_key, state, pages)
    heartbeat: HealthPublisher | None = None
    try:
        heartbeat = HealthPublisher(
            settings.api_url, settings.api_key_id, PublishSecrets.load(secrets_dir).qd_publish_key
        )
    except (FailClosedError, ValueError):
        log.error("no health heartbeat: qd_publish_key or QD_API_URL is unusable")  # the api will show us as down
    return Service(
        ledger=ledger,
        p2=P2Subscriber(settings.p2_symbols, settings.p2_contracts_per_root, rest, sip, opra),
        settings=settings,
        rest=rest,
        budget=budget,
        gate=gate,
        calendar=calendar,
        state=state,
        recorder=recorder,
        sip=sip,
        opra=opra,
        contracts_sha256=digest,
        heartbeat=heartbeat,
        relay=Relay(
            settings.contracts_url,
            clock_url_of(settings.calendar_url),
            assets_url=settings.assets_url,
            internal_hosts=settings.calendar_internal_hosts,
        ),
        pages=pages,
    )


__all__ = ["HaltBook", "Service", "build"]
