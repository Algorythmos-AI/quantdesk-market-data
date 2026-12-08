# Ported from trading-lab-research@96b66c09 src/wt/data/alpaca.py (AlpacaREST.get, bars paging); changes: async httpx, secret-file credentials, feed guard first, token-bucket budget, no 429 retry, coded refusals, no redirects.
"""Alpaca market-data REST, on the data host only.

Order of every request: (1) `require_feed` refuses an unnamed, wrong or paused feed (no request, no token spent);
(2) the budget hands out a token or the request is not sent; (3) one GET, no redirects, no retry. A 429 halves the
budget and pages and raises `RateLimited`; the caller decides what to do, nothing is retried behind its back. A 403
means the subscription does not cover the data: on every route but the two in `NON_GATING_ROUTES`, `on_forbidden`
tells the entitlement gate and the owner is paged. On those two (news, corporate actions) the 403 is logged and
counted by route class (`forbidden_by_route`) and raised as `DATA_ROUTE_FORBIDDEN_403`; the gate is not told.

The owner is told about such a route in two ways that cannot close the gate: one page per route class per New York
day at ROUTE_PAGE_PRIORITY (core raises `PageLostError`, which closes the gate, for a priority-5 page only), resolved
by the next 200 on that route; and `routes_forbidden`, which `/health` shows as a `degraded` check until that 200.
For ROUTE_403_HOLD after the 403 the route is not asked again: the same refusal is raised before a budget token is
taken, and no further line is logged.
"""

from __future__ import annotations

import datetime as dt
import logging
from collections.abc import Callable, Mapping, Sequence
from typing import Any, Final
from urllib.parse import urlsplit

import httpx
from pydantic import SecretStr
from quantdesk_core.clock import ET
from quantdesk_core.config import Environment, FileSecrets, Host, base_url_for

from quantdesk_market_data.budget import RateBudget
from quantdesk_market_data.errors import DataAuthError, RateLimited, UpstreamError
from quantdesk_market_data.feeds import DATA_HOST, OPTION_FEED, STOCK_FEED, require_feed
from quantdesk_market_data.models import Quote, quote_from
from quantdesk_market_data.occ import is_stock_symbol, parse_occ
from quantdesk_market_data.offload import json_of
from quantdesk_market_data.pages import Pages, page, recovered

log = logging.getLogger("qd")
TIMEOUT_S: Final = 10.0
MAX_PAGES: Final = 50
OPTION_SYMBOLS_PER_REQUEST: Final = 100
STOCK_SYMBOLS_PER_REQUEST: Final = 200
# SPY and one SPY option underlying: the probe asks for a chain page, which costs one call and needs no contract id.
PROBE_STOCK: Final = "SPY"
# Route classes. A 403 on a GATING route closes the entitlement gate. The routes set apart below carry data the desk
# can do without (no quote, trade, bar or snapshot); a 403 there makes that route unavailable and nothing else.
GATING: Final = "market_data"
NON_GATING_ROUTES: Final[Mapping[str, str]] = {
    "/v1beta1/news": "news",
    "/v1/corporate-actions": "corporate_actions",
}
ROUTE_403_CODE: Final = "DATA_ROUTE_FORBIDDEN_403"
ROUTE_403_HOLD: Final = dt.timedelta(minutes=5)  # how long a forbidden non-gating route answers from cache
ROUTE_PAGE_PRIORITY: Final = 2  # must stay under 5: a lost priority-5 page closes the entitlement gate
ROUTE_PAGE_KEY: Final = "md-route-403-"  # + the route class


def route_class(path: str) -> str:
    """The class of a data-host path: `news`, `corporate_actions`, or GATING for every other path.

    Only the exact, case-sensitive path of a route named in NON_GATING_ROUTES is set apart. Anything else (a quote,
    bar, snapshot or metadata route, a path under one of the two, a route added later) is GATING: fail closed."""
    return NON_GATING_ROUTES.get(path, GATING)


class DataSecrets(FileSecrets):
    """The data-only key pair: files `/run/secrets/qd_data_key_id` and `/run/secrets/qd_data_secret_key`."""

    qd_data_key_id: SecretStr
    qd_data_secret_key: SecretStr


class DataRest:
    def __init__(
        self,
        key_id: SecretStr,
        secret_key: SecretStr,
        budget: RateBudget,
        *,
        pages: Pages | None = None,
        client: httpx.AsyncClient | None = None,
        base_url: str | None = None,
        on_forbidden: Callable[[], None] | None = None,
        on_rate_limited: Callable[[], None] | None = None,
        now: Callable[[], dt.datetime] = lambda: dt.datetime.now(dt.UTC),
    ) -> None:
        self.base_url = (base_url or base_url_for(Environment.LIVE, Host.DATA)).rstrip("/")
        u = urlsplit(self.base_url)
        if u.scheme != "https" or u.hostname != DATA_HOST or u.username or u.password or u.query or u.fragment:
            raise ValueError("market-data REST talks to https://data.alpaca.markets only")
        self.budget = budget
        self.requests_sent = 0
        self.last_rate_headers: dict[str, str] = {}
        self.forbidden_by_route: dict[str, int] = {}  # 403 answers of the data host, by non-gating route class
        self.routes_forbidden: set[str] = set()  # non-gating route classes whose last answer of the two was a 403
        self._route_hold: dict[str, dt.datetime] = {}  # route class -> when it may be asked again
        self._route_paged_on: dict[str, dt.date] = {}  # route class -> the New York day of its last page
        self._route_page_open: set[str] = set()  # route classes paged and not yet resolved
        self._pages = pages
        self._paged: set[str] = set()
        self._on_forbidden = on_forbidden
        self._on_rate_limited = on_rate_limited
        self._now = now
        self._headers = {
            "APCA-API-KEY-ID": key_id.get_secret_value(),
            "APCA-API-SECRET-KEY": secret_key.get_secret_value(),
        }
        self._client = client or httpx.AsyncClient(timeout=TIMEOUT_S, follow_redirects=False)

    async def aclose(self) -> None:
        await self._client.aclose()

    async def get(self, path: str, params: Mapping[str, Any] | Sequence[tuple[str, Any]] | None = None) -> Any:
        """One guarded GET; the decoded JSON. Raises a coded refusal for anything else."""
        url = f"{self.base_url}{path}"
        require_feed(url, params)  # first: a refused request costs no token and goes nowhere
        cls = route_class(path)
        until = self._route_hold.get(cls)
        # Inside the interval after a 403 on this non-gating route: no token, no request, no line. A clock that went
        # backwards cannot stretch it: the interval is the ROUTE_403_HOLD before `until` and nothing earlier.
        if until is not None and until - ROUTE_403_HOLD <= self._now() < until:
            raise DataAuthError(ROUTE_403_CODE, "the subscription does not cover this route")
        await self.budget.acquire()
        self.requests_sent += 1
        try:
            r = await self._client.get(url, params=params, headers=self._headers)  # type: ignore[arg-type]
        except httpx.HTTPError as e:
            raise UpstreamError("UPSTREAM_TRANSPORT", e.__class__.__name__) from None
        self.last_rate_headers = {
            k: r.headers[k]
            for k in ("x-ratelimit-limit", "x-ratelimit-remaining", "x-ratelimit-reset")
            if k in r.headers
        }
        if r.status_code == 429:
            ra = r.headers.get("retry-after", "")
            self.budget.on_429(float(ra) if ra.replace(".", "", 1).isdigit() else None)
            if self._on_rate_limited is not None:
                self._on_rate_limited()
            raise RateLimited("REST_429", "the data host answered 429; the budget was halved")
        if r.status_code == 401:
            self._paged.add("md-data-401")
            page(self._pages, "md-data-401", "DATA_AUTH_401", 5)
            raise DataAuthError("DATA_AUTH_401", "the data host refused the credentials")
        if r.status_code == 403:
            if cls != GATING:  # this route's data is unavailable; the gate that guards quote data is not touched
                self._route_forbidden(cls)
                raise DataAuthError(ROUTE_403_CODE, "the subscription does not cover this route")
            if self._on_forbidden is not None:
                self._on_forbidden()
            self._paged.add("md-data-403")
            page(self._pages, "md-data-403", "DATA_FORBIDDEN_403", 5)
            raise DataAuthError("DATA_FORBIDDEN_403", "the subscription does not cover this data")
        if r.status_code != 200:
            raise UpstreamError(f"UPSTREAM_{r.status_code}", "unexpected status")
        # A 200 means the credentials work again; only a 200 on a gating route says the subscription does.
        cleared = {k for k in self._paged if k != "md-data-403" or cls == GATING}
        for key in sorted(cleared):
            recovered(self._pages, key, key.replace("md-data-", "DATA_").replace("-", "_").upper())
        self._paged -= cleared
        if cls != GATING:  # this route answers again; only its own 200 says so
            self._route_hold.pop(cls, None)
            self.routes_forbidden.discard(cls)
            if cls in self._route_page_open:
                self._route_page_open.discard(cls)
                recovered(self._pages, ROUTE_PAGE_KEY + cls, ROUTE_403_CODE)
        try:
            return await json_of(r)
        except ValueError:
            raise UpstreamError("UPSTREAM_NOT_JSON") from None

    def _route_forbidden(self, cls: str) -> None:
        """A 403 from the data host on a non-gating route: count it, log one line, hold the route, tell the owner."""
        now = self._now()
        n = self.forbidden_by_route[cls] = self.forbidden_by_route.get(cls, 0) + 1
        log.warning("403 on a non-gating route", extra={"route": cls, "count": n})
        self._route_hold[cls] = now + ROUTE_403_HOLD
        self.routes_forbidden.add(cls)
        day = now.astimezone(ET).date()
        if self._route_paged_on.get(cls) != day:  # core's own latch lasts 30 minutes: the day is kept here
            self._route_paged_on[cls] = day
            self._route_page_open.add(cls)
            page(self._pages, ROUTE_PAGE_KEY + cls, ROUTE_403_CODE, ROUTE_PAGE_PRIORITY, cls)

    # ---- quotes ----
    async def stock_latest_quote(self, symbol: str, feed: str = STOCK_FEED) -> Quote:
        if not is_stock_symbol(symbol):
            raise ValueError("not a stock symbol")
        doc = await self.get(f"/v2/stocks/{symbol}/quotes/latest", {"feed": feed})
        q = doc.get("quote") if isinstance(doc, dict) else None
        if not isinstance(q, dict):
            raise UpstreamError("UPSTREAM_SHAPE", "no quote object")
        return quote_from(symbol, q, "stock", self._now(), "rest")

    async def option_latest_quotes(self, occs: Sequence[str], feed: str = OPTION_FEED) -> dict[str, Quote]:
        if not occs or len(occs) > OPTION_SYMBOLS_PER_REQUEST or any(parse_occ(o) is None for o in occs):
            raise ValueError("1 to 100 standard OCC symbols")
        doc = await self.get("/v1beta1/options/quotes/latest", {"symbols": ",".join(occs), "feed": feed})
        raw = doc.get("quotes") if isinstance(doc, dict) else None
        if not isinstance(raw, dict):
            raise UpstreamError("UPSTREAM_SHAPE", "no quotes object")
        now = self._now()
        return {s: quote_from(s, q, "option", now, "rest") for s, q in raw.items() if s in occs and isinstance(q, dict)}

    # ---- bars ----
    async def stock_bars(
        self,
        symbols: Sequence[str],
        timeframe: str,
        start: str,
        end: str,
        adjustment: str = "raw",
        feed: str = STOCK_FEED,
    ) -> dict[str, list[dict[str, Any]]]:
        """Bars for up to 200 symbols, all pages, as Alpaca sends them (`t o h l c v n vw`)."""
        if not symbols or len(symbols) > STOCK_SYMBOLS_PER_REQUEST or not all(is_stock_symbol(s) for s in symbols):
            raise ValueError("1 to 200 stock symbols")
        params: dict[str, Any] = {
            "symbols": ",".join(symbols),
            "timeframe": timeframe,
            "start": start,
            "end": end,
            "feed": feed,
            "adjustment": adjustment,
            "limit": 10000,
        }
        out: dict[str, list[dict[str, Any]]] = {s: [] for s in symbols}
        for _ in range(MAX_PAGES):
            doc = await self.get("/v2/stocks/bars", params)
            bars = doc.get("bars") if isinstance(doc, dict) else None
            if not isinstance(bars, dict):
                raise UpstreamError("UPSTREAM_SHAPE", "no bars object")
            for sym, rows in bars.items():
                if sym in out and isinstance(rows, list):
                    out[sym].extend(r for r in rows if isinstance(r, dict))
            token = doc.get("next_page_token")
            if not token:
                return out
            params = {**params, "page_token": token}
        raise UpstreamError("UPSTREAM_TOO_MANY_PAGES")

    async def trade_conditions(self, tape: str) -> dict[str, str]:
        """Alpaca's code-to-name map for trade conditions (a no-feed metadata path)."""
        doc = await self.get("/v2/stocks/meta/conditions/trade", {"tape": tape})
        if not isinstance(doc, dict):
            raise UpstreamError("UPSTREAM_SHAPE")
        return {str(k): str(v) for k, v in doc.items()}

    # ---- raw passthroughs for the engines (the answer is Alpaca's own body) ----
    async def option_chain(self, root: str, params: Mapping[str, Any], feed: str = OPTION_FEED) -> dict[str, Any]:
        doc = await self.get(f"/v1beta1/options/snapshots/{root}", {**params, "feed": feed, "limit": 1000})
        if not isinstance(doc, dict) or not isinstance(doc.get("snapshots"), dict):
            raise UpstreamError("UPSTREAM_SHAPE", "no snapshots object")
        return doc

    async def stock_snapshots(self, symbols: Sequence[str], feed: str = STOCK_FEED) -> dict[str, Any]:
        doc = await self.get("/v2/stocks/snapshots", {"symbols": ",".join(symbols), "feed": feed})
        if not isinstance(doc, dict):
            raise UpstreamError("UPSTREAM_SHAPE", "not an object")
        return doc

    async def corporate_actions(self, params: Mapping[str, Any]) -> dict[str, Any]:
        doc = await self.get("/v1/corporate-actions", params)
        if not isinstance(doc, dict):
            raise UpstreamError("UPSTREAM_SHAPE", "not an object")
        return doc

    async def news(self, params: Mapping[str, Any]) -> dict[str, Any]:
        doc = await self.get("/v1beta1/news", params)
        if not isinstance(doc, dict) or not isinstance(doc.get("news"), list):
            raise UpstreamError("UPSTREAM_SHAPE", "no news list")
        return doc

    # ---- the entitlement probes: one cheap call each, the feed named ----
    async def probe_sip(self) -> int:
        """HTTP status 200 when the account may read SIP. Anything else raises a coded refusal."""
        await self.get(f"/v2/stocks/{PROBE_STOCK}/quotes/latest", {"feed": STOCK_FEED})
        return 200

    async def probe_opra(self) -> int:
        await self.get(f"/v1beta1/options/snapshots/{PROBE_STOCK}", {"feed": OPTION_FEED, "limit": 1})
        return 200
