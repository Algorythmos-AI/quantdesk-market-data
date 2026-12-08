"""Which 403 closes the entitlement gate.

The gate guards quote, bar and snapshot data. A 403 on a route that carries that data (or on any route not named
below) closes it at once, as it always has. A 403 on the news or corporate-actions route says only that the
subscription does not cover that route: it is logged and counted, the route answers 503, and the gate stays as it was.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any

import httpx
import pytest

from quantdesk_market_data.api import make_app
from quantdesk_market_data.errors import DataAuthError
from quantdesk_market_data.logs import JsonFormatter
from quantdesk_market_data.rest import GATING, route_class
from quantdesk_market_data.service import Service
from tests.helpers import data_handler, make_service

OCC = "AAPL261218C00200000"
PROBES = ("/v2/stocks/SPY/quotes/latest", "/v1beta1/options/snapshots/SPY")


def forbid(path: str) -> Callable[[httpx.Request], httpx.Response]:
    """The data host answers 403 on exactly `path`; the two probe routes and everything else answer as usual."""
    usual = data_handler()

    def handle(r: httpx.Request) -> httpx.Response:
        if r.url.path == path:
            return httpx.Response(403, json={"message": "subscription does not permit"})
        if r.url.path == "/v1beta1/news":
            return httpx.Response(200, json={"news": []})
        if r.url.path == "/v1/corporate-actions":
            return httpx.Response(200, json={"corporate_actions": {}})
        return usual(r)

    return handle


GATING_CALLS: list[tuple[str, str, Callable[[Service], Awaitable[Any]]]] = [
    ("stock latest quote", "/v2/stocks/AAPL/quotes/latest", lambda s: s.stock_quote("AAPL")),
    ("option latest quotes", "/v1beta1/options/quotes/latest", lambda s: s.option_quote(OCC)),
    ("stock bars", "/v2/stocks/bars", lambda s: s.bars("AAPL", "1Day", "2026-11-01", "2026-11-30", "raw")),
    ("stock snapshots", "/v2/stocks/snapshots", lambda s: s.snapshots("AAPL")),
    ("option chain snapshots", "/v1beta1/options/snapshots/AAPL", lambda s: s.option_chain("AAPL", *[None] * 5)),
    ("stock metadata", "/v2/stocks/meta/conditions/trade", lambda s: s.rest.trade_conditions("A")),
]


@pytest.mark.parametrize(("name", "path", "call"), GATING_CALLS, ids=[c[0] for c in GATING_CALLS])
async def test_a_403_on_a_quote_bar_or_snapshot_route_still_closes_the_gate_at_once(
    tmp_path: Path, name: str, path: str, call: Callable[[Service], Awaitable[Any]]
) -> None:
    svc, _, pages = make_service(tmp_path, forbid(path))
    assert await svc.gate.probe()
    with pytest.raises(DataAuthError) as e:
        await call(svc)
    assert e.value.codes == ("DATA_FORBIDDEN_403",)
    assert not svc.gate.ok
    assert ("md-data-403", 5) in [(f[0], f[3]) for f in pages.fired]  # the priority-5 page, as before
    assert svc.rest.forbidden_by_route == {}  # nothing is filed as a route the desk can live without


NON_GATING_CALLS: list[tuple[str, str, Callable[[Service], Awaitable[Any]]]] = [
    ("news", "/v1beta1/news", lambda s: s.news("AAPL", None, None, None, None)),
    ("corporate_actions", "/v1/corporate-actions", lambda s: s.corporate_actions("AAPL", None, None, None)),
]


@pytest.mark.parametrize(("name", "path", "call"), NON_GATING_CALLS, ids=[c[0] for c in NON_GATING_CALLS])
async def test_a_403_on_news_or_corporate_actions_does_not_close_the_gate(
    tmp_path: Path, name: str, path: str, call: Callable[[Service], Awaitable[Any]]
) -> None:
    svc, _, pages = make_service(tmp_path, forbid(path))
    assert await svc.gate.probe()
    for _ in range(2):
        with pytest.raises(DataAuthError) as e:  # that route's data is unavailable, with a code of its own
            await call(svc)
        assert e.value.codes == ("DATA_ROUTE_FORBIDDEN_403",)
    assert svc.gate.ok  # the gate that guards quotes is untouched
    assert svc.rest.forbidden_by_route == {name: 2}  # counted, by route class
    assert not [f for f in pages.fired if f[3] == 5]  # no priority-5 page: a lost one would close the gate itself
    q = await svc.stock_quote("AAPL")  # and quote data is still served
    assert q["feed"] == "sip"
    assert svc.budget_view()["forbidden_by_route"] == {name: 2}


async def test_a_403_on_news_answers_503_on_that_route_only(tmp_path: Path) -> None:
    svc, _, _ = make_service(tmp_path, forbid("/v1beta1/news"))
    assert await svc.gate.probe()
    c = httpx.AsyncClient(transport=httpx.ASGITransport(app=make_app(svc)), base_url="http://md")
    r = await c.get("/news?symbols=AAPL")
    assert r.status_code == 503 and r.json()["error"]["codes"] == ["DATA_ROUTE_FORBIDDEN_403"]
    assert (await c.get("/quote/AAPL")).status_code == 200
    assert (await c.get("/entitlement")).json()["ok"] is True


async def test_a_non_gating_403_is_logged_with_the_route_class_and_no_path_or_symbol(tmp_path: Path) -> None:
    svc, _, _ = make_service(tmp_path, forbid("/v1beta1/news"))
    assert await svc.gate.probe()
    seen: list[logging.LogRecord] = []

    class Keep(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            seen.append(record)

    log, keep = logging.getLogger("qd"), Keep()
    log.addHandler(keep)  # on the logger itself: another test's logs.setup() may have turned propagation off
    try:
        with pytest.raises(DataAuthError):
            await svc.news("AAPL", None, None, None, None)
    finally:
        log.removeHandler(keep)
    rec = [r for r in seen if getattr(r, "route", None) == "news"]
    assert len(rec) == 1 and rec[0].levelno == logging.WARNING and rec[0].count == 1  # type: ignore[attr-defined]
    line = JsonFormatter().format(rec[0])  # the line as it is written
    assert json.loads(line)["event"] == "403 on a non-gating route"
    assert "AAPL" not in line and "/v1beta1" not in line and "symbols" not in line


@pytest.mark.parametrize(
    "path",
    [
        "/v2/stocks/AAPL/quotes/latest",
        "/v2/stocks/AAPL/trades/latest",
        "/v2/stocks/bars",
        "/v2/stocks/snapshots",
        "/v1beta1/options/quotes/latest",
        "/v1beta1/options/trades/latest",
        "/v1beta1/options/bars",
        "/v1beta1/options/snapshots/AAPL",
        "/v2/stocks/meta/conditions/trade",
        "/v1beta1/options/meta/exchanges",
        "/v3/something/new",  # a route nobody has seen yet
        "",
        "/",
        "/v1beta1/news/AAPL",  # near misses: only the exact two routes are set apart
        "/v1beta1/newsletter",
        "/v2/stocks/NEWS/quotes/latest",
        "/V1BETA1/NEWS",
        "/v1/corporate-actions/splits",
        "/v1/corporate-actions/../../v2/stocks/bars",
        "/v2/corporate-actions",
    ],
)
def test_an_unknown_or_new_route_is_a_gating_route(path: str) -> None:
    assert route_class(path) == GATING


def test_only_the_exact_news_and_corporate_actions_routes_are_set_apart() -> None:
    assert route_class("/v1beta1/news") == "news"
    assert route_class("/v1/corporate-actions") == "corporate_actions"


async def test_a_200_on_a_non_gating_route_does_not_resolve_the_403_page_of_a_gating_route(tmp_path: Path) -> None:
    svc, _, pages = make_service(tmp_path, forbid("/v2/stocks/AAPL/quotes/latest"))
    assert await svc.gate.probe()
    with pytest.raises(DataAuthError):
        await svc.stock_quote("AAPL")
    assert "md-data-403" in pages.fired_keys()
    await svc.rest.news({"symbols": "AAPL"})  # the news route answers 200
    assert "md-data-403" not in [r[0] for r in pages.resolved]  # news cannot speak for quote data
    assert not svc.gate.ok
    await svc.rest.stock_latest_quote("MSFT")  # a quote route answering 200 can
    assert "md-data-403" in [r[0] for r in pages.resolved]
