"""The internal HTTP API for the engines and the execution gateway. Response shapes: docs/api.md.

No authentication: the service is reachable only on the compose networks (qd-internal, qd-engines); nothing is
published on the host. Every refusal is JSON `{"error": {"codes": [...], "detail": "..."}}`:

  400 an input that is not a symbol, date or timeframe          503 a refusal that means "serve nothing":
  404 an unknown route                                              entitlement not proven, calendar unavailable,
                                                                    rate budget, upstream failure, feed refused
"""

from __future__ import annotations

import datetime as dt
from typing import Any

from quantdesk_core.clock import CalendarError
from quantdesk_core.errors import FailClosedError
from quantdesk_core.ids import IdError, parse_intent_id
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from starlette.routing import Route

from quantdesk_market_data.errors import QuoteNotFound, RateLimited
from quantdesk_market_data.service import Service

NO_STORE = {"Cache-Control": "no-store"}


FEED_HEADER = "x-qd-feed"
LAG_MAX_HEADER = "x-qd-loop-lag-max-ms"  # event-loop lag since start, from looplag.LoopLag; the body stays the contract
LAG_P99_HEADER = "x-qd-loop-lag-p99-ms"
TAPE_BUFFER_HEADER = "x-qd-tape-buffer-pct"  # the tape's buffer now, in % of its bound (headroom: 100 less this)


def _ok(doc: dict[str, Any], status: int = 200, feed: str | None = None) -> JSONResponse:
    """`feed` stamps the answer with the feed it came from (`sip` or `opra`); routes that carry neither stay unstamped."""
    return JSONResponse(doc, status_code=status, headers={**NO_STORE, **({FEED_HEADER: feed} if feed else {})})


def _err(
    status: int, codes: list[str] | tuple[str, ...], detail: str = "", headers: dict[str, str] | None = None
) -> JSONResponse:
    return JSONResponse(
        {"error": {"codes": list(codes), "detail": detail}}, status_code=status, headers={**NO_STORE, **(headers or {})}
    )


def _date(v: str | None) -> dt.date | None:
    return dt.date.fromisoformat(v) if v else None


def make_app(service: Service) -> Starlette:
    async def guarded(fn: Any, feed: str | None = None) -> Response:
        try:
            return _ok(await fn(), feed=feed)
        except ValueError as e:
            return _err(400, ["BAD_REQUEST"], e.__class__.__name__ if not str(e) else str(e)[:120])
        except QuoteNotFound as e:
            return _err(404, e.codes)
        except RateLimited as e:
            return _err(503, e.codes, headers={"Retry-After": "30"})
        except CalendarError as e:
            return _err(503, e.codes)
        except FailClosedError as e:
            return _err(503, e.codes)

    async def quote(request: Request) -> Response:
        symbol = request.path_params["symbol"].upper()
        return await guarded(lambda: service.stock_quote(symbol), "sip")

    async def option_quote(request: Request) -> Response:
        occ = request.path_params["occ"].upper()
        return await guarded(lambda: service.option_quote(occ), "opra")

    async def bars(request: Request) -> Response:
        q = request.query_params
        if "symbols" in q:  # the multi-symbol form: {"bars": {SYM: [...]}, "next_page_token": null}
            try:
                symbols, timeframe, start, end = (q[k] for k in ("symbols", "timeframe", "start", "end"))
            except KeyError:
                return _err(400, ["BAD_REQUEST"], "symbols, timeframe, start and end are required")
            return await guarded(
                lambda: service.bars_multi(symbols, timeframe, start, end, q.get("adjustment") or "raw"), "sip"
            )
        try:
            symbol, timeframe, start, end = (q[k] for k in ("symbol", "timeframe", "start", "end"))
        except KeyError:
            return _err(400, ["BAD_REQUEST"], "symbol, timeframe, start and end are required")
        return await guarded(
            lambda: service.bars(symbol.upper(), timeframe, start, end, q.get("adjustment", "split"), q.get("asof")),
            "sip",
        )

    async def option_chain(request: Request) -> Response:
        root, q = request.path_params["root"].upper(), request.query_params
        return await guarded(
            lambda: service.option_chain(
                root,
                q.get("expiry") or q.get("expiration_date"),
                q.get("strike_min") or q.get("strike_price_gte"),
                q.get("strike_max") or q.get("strike_price_lte"),
                q.get("type"),
                q.get("page_token"),
                q.get("expiry_gte") or q.get("expiration_date_gte"),
                q.get("expiry_lte") or q.get("expiration_date_lte"),
            ),
            "opra",
        )

    async def option_contracts(request: Request) -> Response:
        root, q = request.path_params["root"].upper(), request.query_params
        return await guarded(
            lambda: service.option_contracts(
                root,
                q.get("expiry"),
                q.get("expiry_gte") or q.get("expiration_date_gte"),
                q.get("expiry_lte") or q.get("expiration_date_lte"),
                q.get("type"),
                q.get("strike_gte") or q.get("strike_price_gte"),
                q.get("strike_lte") or q.get("strike_price_lte"),
                q.get("last"),
            )
        )

    async def assets(request: Request) -> Response:
        q = request.query_params
        return await guarded(
            lambda: service.assets(q.get("status"), q.get("asset_class"), q.get("exchange"), q.get("tradable"))
        )

    async def snapshots(request: Request) -> Response:
        q = request.query_params
        return await guarded(lambda: service.snapshots(q.get("symbols")), "sip")

    async def corporate_actions(request: Request) -> Response:
        q = request.query_params
        return await guarded(
            lambda: service.corporate_actions(q.get("symbols"), q.get("start"), q.get("end"), q.get("page_token"))
        )

    async def news(request: Request) -> Response:
        q = request.query_params
        return await guarded(
            lambda: service.news(q.get("symbols"), q.get("start"), q.get("end"), q.get("limit"), q.get("page_token"))
        )

    async def halt(request: Request) -> Response:
        symbol = request.path_params["symbol"].upper()

        async def f() -> dict[str, Any]:
            return service.halt(symbol)

        return await guarded(f, "sip")

    async def calendar(request: Request) -> Response:
        q = request.query_params

        async def f() -> dict[str, Any]:
            return await service.calendar_view(_date(q.get("start")), _date(q.get("end")))

        return await guarded(f)

    async def arrival(request: Request) -> Response:
        try:
            body = await request.json()
            intent_id = body["intent_id"]
            symbol, occ = body.get("symbol"), body.get("occ")
            if not isinstance(intent_id, str) or not all(x is None or isinstance(x, str) for x in (symbol, occ)):
                raise TypeError
        except (ValueError, KeyError, TypeError):
            return _err(400, ["BAD_REQUEST"], "body is {intent_id, symbol | occ}")
        try:
            parse_intent_id(intent_id)
        except IdError:
            return _err(400, ["BAD_REQUEST"], "intent_id is malformed")
        return await guarded(
            lambda: service.arrival(intent_id, symbol.upper() if symbol else None, occ.upper() if occ else None)
        )

    async def entitlement(_: Request) -> Response:
        return _ok(service.entitlement())

    async def budget(_: Request) -> Response:
        return _ok(service.budget_view())

    async def streams(_: Request) -> Response:
        return _ok(service.streams_view())

    async def health(_: Request) -> Response:
        # The body is the health contract and nothing else (the api validates it); the loop-lag numbers ride as headers.
        doc = service.health()
        lag = service.lag.snapshot()
        buf = round(100 * service.recorder.buffer_bytes() / service.recorder.max_buffer_bytes, 1)
        headers = {
            **NO_STORE,
            LAG_MAX_HEADER: str(lag["max_ms"]),
            LAG_P99_HEADER: str(lag["p99_ms"]),
            TAPE_BUFFER_HEADER: str(buf),
        }
        return JSONResponse(doc, status_code=200 if doc["status"] != "down" else 503, headers=headers)

    return Starlette(
        routes=[
            Route("/quote/{symbol}", quote),
            Route("/option/quote/{occ}", option_quote),
            Route("/bars", bars),
            Route("/option/chain/{root}", option_chain),
            Route("/option/contracts/{root}", option_contracts),
            Route("/assets", assets),
            Route("/snapshots", snapshots),
            Route("/corporate_actions", corporate_actions),
            Route("/news", news),
            Route("/arrival", arrival, methods=["POST"]),
            Route("/halt/{symbol}", halt),
            Route("/calendar", calendar),
            Route("/entitlement", entitlement),
            Route("/budget", budget),
            Route("/streams", streams),
            Route("/health", health),
        ]
    )
