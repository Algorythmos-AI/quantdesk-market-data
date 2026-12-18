"""Which 403 closes the entitlement gate.

The gate guards quote, bar and snapshot data. A 403 on a route that carries that data (or on any route not named
below) closes it at once, as it always has. A 403 on the news or corporate-actions route says only that the
subscription does not cover that route: it is logged and counted, the route answers 503, and the gate stays as it was.
"""

from __future__ import annotations

import datetime as dt
import json
import logging
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any

import httpx
import pytest
from pydantic import SecretStr
from quantdesk_core.alerts import Alerts
from quantdesk_core.telegram import TelegramTarget

from quantdesk_market_data.api import make_app
from quantdesk_market_data.errors import DataAuthError
from quantdesk_market_data.logs import JsonFormatter
from quantdesk_market_data.pages import DatedPages, page
from quantdesk_market_data.rest import GATING, route_class
from quantdesk_market_data.service import Service
from tests.helpers import T0, data_handler, make_service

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
    assert svc.rest.forbidden_by_route == {name: 1}  # the data host's 403s by route class; the second came from cache
    assert not [f for f in pages.fired if f[3] == 5]  # no priority-5 page: a lost one would close the gate itself
    q = await svc.stock_quote("AAPL")  # and quote data is still served
    assert q["feed"] == "sip"
    assert svc.budget_view()["forbidden_by_route"] == {name: 1}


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


# ---- the owner is told, the gate is not: a low-priority page per route class, a /health entry, a short cache ----
NEWS, ACTIONS, QUOTE = "/v1beta1/news", "/v1/corporate-actions", "/v2/stocks/AAPL/quotes/latest"
ROUTE_KEY = "md-route-403-news"


class Now:
    """A clock the test moves."""

    def __init__(self, t: dt.datetime = T0) -> None:
        self.t = t

    def __call__(self) -> dt.datetime:
        return self.t

    def advance(self, **kw: float) -> None:
        self.t += dt.timedelta(**kw)


class Host:
    """The data host with a status per path that the test changes; every other path answers as usual."""

    def __init__(self, **status: int) -> None:
        self.status = {
            NEWS: 200,
            ACTIONS: 200,
            **{{"news": NEWS, "actions": ACTIONS, "quote": QUOTE}[k]: v for k, v in status.items()},
        }
        self._usual = forbid("")

    def set(self, path: str, status: int) -> None:
        self.status[path] = status

    def __call__(self, r: httpx.Request) -> httpx.Response:
        if self.status.get(r.url.path, 200) == 403:
            return httpx.Response(403, json={"message": "subscription does not permit"})
        return self._usual(r)


async def ask_news(svc: Service) -> str:
    """One /news request through the client: "ok", or the refusal's code."""
    try:
        await svc.rest.news({"symbols": "AAPL"})
    except DataAuthError as e:
        return e.codes[0]
    return "ok"


def closed(svc: Service) -> bool:
    return svc.gate.page_lost_active and not svc.gate.ok  # read afresh: mypy narrows a repeated attribute


class Records(logging.Handler):
    def __init__(self) -> None:
        super().__init__()
        self.seen: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.seen.append(record)

    def routes(self) -> list[str]:
        return [r.route for r in self.seen if hasattr(r, "route")]


async def test_a_non_gating_403_pages_the_owner_once_at_low_priority_with_the_route_class_only(tmp_path: Path) -> None:
    svc, _, pages = make_service(tmp_path, Host(news=403))
    assert await svc.gate.probe()
    assert await ask_news(svc) == "DATA_ROUTE_FORBIDDEN_403"
    mine = [f for f in pages.fired if f[0] == ROUTE_KEY]
    assert len(mine) == 1
    _, _, message, priority = mine[0]
    assert message == "data_route_forbidden_403 news"  # the code in page form and the route class: no path, no symbol
    assert priority <= 3  # only a priority-5 page can be lost in the way that closes the gate
    assert svc.gate.ok


async def test_a_route_that_stays_forbidden_pages_at_most_once_per_new_york_day(tmp_path: Path) -> None:
    now, host = Now(), Host(news=403)
    svc, _, pages = make_service(tmp_path, host, rest_now=now)
    assert await svc.gate.probe()
    for _ in range(12):  # six hours of 403s, asked again every 31 minutes: past core's 30-minute latch each time
        assert await ask_news(svc) == "DATA_ROUTE_FORBIDDEN_403"
        now.advance(minutes=31)
    assert pages.fired_keys().count(ROUTE_KEY) == 1
    host.set(NEWS, 200)  # the route comes back, and is lost again the same day: still one page that day
    assert await ask_news(svc) == "ok"
    host.set(NEWS, 403)
    assert await ask_news(svc) == "DATA_ROUTE_FORBIDDEN_403"
    assert pages.fired_keys().count(ROUTE_KEY) == 1
    now.advance(days=1)  # the next New York day pages again
    assert await ask_news(svc) == "DATA_ROUTE_FORBIDDEN_403"
    assert pages.fired_keys().count(ROUTE_KEY) == 2
    assert pages.fired_keys().count("md-route-403-corporate_actions") == 0  # a page per route class, not for both


async def test_the_new_york_day_of_the_page_is_not_the_utc_day(tmp_path: Path) -> None:
    now = Now(dt.datetime(2026, 12, 1, 3, 0, tzinfo=dt.UTC))  # 22:00 New York on 30 November
    svc, _, pages = make_service(tmp_path, Host(news=403), rest_now=now)
    assert await svc.gate.probe()
    assert await ask_news(svc) == "DATA_ROUTE_FORBIDDEN_403"
    now.advance(hours=1, minutes=30)  # 23:30 New York, the same day there (and still 1 December in UTC)
    assert await ask_news(svc) == "DATA_ROUTE_FORBIDDEN_403"
    assert pages.fired_keys().count(ROUTE_KEY) == 1
    now.advance(hours=1)  # 00:30 New York on 1 December
    assert await ask_news(svc) == "DATA_ROUTE_FORBIDDEN_403"
    assert pages.fired_keys().count(ROUTE_KEY) == 2


async def test_the_route_page_is_resolved_by_the_next_200_on_that_route_and_by_no_other(tmp_path: Path) -> None:
    now, host = Now(), Host(news=403)
    svc, _, pages = make_service(tmp_path, host, rest_now=now)
    assert await svc.gate.probe()
    assert await ask_news(svc) == "DATA_ROUTE_FORBIDDEN_403"
    await svc.rest.stock_latest_quote("AAPL")  # a quote 200
    await svc.rest.corporate_actions({"symbols": "AAPL"})  # the other route's 200
    assert ROUTE_KEY not in [r[0] for r in pages.resolved]
    host.set(NEWS, 200)
    now.advance(seconds=300)
    assert await ask_news(svc) == "ok"
    assert [r[0] for r in pages.resolved].count(ROUTE_KEY) == 1
    assert [r[2] for r in pages.resolved if r[0] == ROUTE_KEY] == ["data_route_forbidden_403 recovered"]
    assert await ask_news(svc) == "ok"  # a later 200 resolves nothing again
    assert [r[0] for r in pages.resolved].count(ROUTE_KEY) == 1


async def test_a_200_on_a_route_that_was_never_forbidden_resolves_nothing(tmp_path: Path) -> None:
    svc, _, pages = make_service(tmp_path, Host())
    assert await svc.gate.probe()
    assert await ask_news(svc) == "ok"
    await svc.rest.corporate_actions({"symbols": "AAPL"})
    assert not [r for r in pages.resolved if r[0].startswith("md-route-403")]


TARGET = TelegramTarget.of(SecretStr("4242:fake-token-for-tests-only_x"), "-1007")  # test values


async def test_a_route_page_that_is_lost_does_not_close_the_gate_while_a_lost_priority_5_page_does(
    tmp_path: Path,
) -> None:
    """Through core's real Alerts, with a phone that refuses every page (the bot is blocked): nothing is delivered
    and nothing can be spooled, which is core's "lost"."""
    attempts: list[str] = []

    def refuse(r: httpx.Request) -> httpx.Response:
        attempts.append(json.loads(r.content)["text"])
        return httpx.Response(403, json={"ok": False})

    alerts = Alerts(tmp_path / "alerts", TARGET, transport=httpx.MockTransport(refuse))
    pages = DatedPages(alerts, today=T0.date)
    svc, _, _ = make_service(tmp_path, Host(news=403), pages=pages)  # type: ignore[arg-type]
    pages.on_lost = svc.gate.page_lost  # as the running service wires it
    assert await svc.gate.probe()
    assert await ask_news(svc) == "DATA_ROUTE_FORBIDDEN_403"
    assert [a for a in attempts if "data_route_forbidden_403 news" in a]  # the page was tried, and refused
    # and not spooled: it is lost. Core 0.3.0 spools per channel (`spool/<channel>/`), so a glob of `spool/*.json`
    # would pass whatever happened; spool_count() counts every channel's spool and 0.2.0's flat one.
    assert alerts.spool_count() == 0
    assert pages.lost == 0 and not svc.gate.page_lost_active and svc.gate.ok
    assert (await svc.stock_quote("AAPL"))["feed"] == "sip"  # quote data is still served
    page(pages, "md-x", "SOME_INCIDENT", 5)  # the control: the same phone loses a priority-5 page
    assert pages.lost == 1
    assert closed(svc)


async def test_after_a_non_gating_403_the_route_answers_from_cache_for_five_minutes(tmp_path: Path) -> None:
    now, host = Now(), Host(news=403)
    svc, mock, _ = make_service(tmp_path, host, rest_now=now)
    assert await svc.gate.probe()
    keep, log = Records(), logging.getLogger("qd")
    log.addHandler(keep)
    try:
        assert await ask_news(svc) == "DATA_ROUTE_FORBIDDEN_403"  # the one request that reaches the data host
        sent, tokens, lines = len(mock.requests), svc.budget.snapshot()["tokens"], keep.routes()
        assert lines == ["news"]
        host.set(NEWS, 200)  # even a route that would answer now is not asked inside the interval
        for seconds in (0, 1, 149, 149):  # 0 s, 1 s, 150 s and 299 s after the 403
            now.advance(seconds=seconds)
            assert await ask_news(svc) == "DATA_ROUTE_FORBIDDEN_403"
        assert len(mock.requests) == sent and svc.rest.requests_sent == sent  # nothing was sent
        assert svc.budget.snapshot()["tokens"] == tokens  # no budget token was spent
        assert keep.routes() == lines  # and no further warning line was written
        assert svc.rest.forbidden_by_route == {"news": 1}
        now.advance(seconds=1)  # 300 s: the route is asked again
        assert await ask_news(svc) == "ok"
        assert len(mock.requests) == sent + 1
    finally:
        log.removeHandler(keep)


async def test_a_403_after_the_interval_starts_a_new_interval_with_one_more_line(tmp_path: Path) -> None:
    now = Now()
    svc, mock, _ = make_service(tmp_path, Host(news=403), rest_now=now)
    assert await svc.gate.probe()
    keep, log = Records(), logging.getLogger("qd")
    log.addHandler(keep)
    try:
        assert await ask_news(svc) == "DATA_ROUTE_FORBIDDEN_403"
        sent = len(mock.requests)
        now.advance(seconds=300)
        assert await ask_news(svc) == "DATA_ROUTE_FORBIDDEN_403"  # asked again, still forbidden
        now.advance(seconds=299)
        assert await ask_news(svc) == "DATA_ROUTE_FORBIDDEN_403"  # from cache: 299 s after the second 403
        assert len(mock.requests) == sent + 1
        assert keep.routes() == ["news", "news"]
        assert svc.rest.forbidden_by_route == {"news": 2}
    finally:
        log.removeHandler(keep)


async def test_the_cache_holds_one_route_class_only_and_never_a_gating_route(tmp_path: Path) -> None:
    host = Host(news=403)
    svc, mock, _ = make_service(tmp_path, host)
    assert await svc.gate.probe()
    assert await ask_news(svc) == "DATA_ROUTE_FORBIDDEN_403"
    sent = len(mock.requests)
    assert (await svc.rest.corporate_actions({"symbols": "AAPL"})) == {"corporate_actions": {}}  # the other route
    await svc.rest.stock_latest_quote("AAPL")  # and quote data are asked and served as usual
    assert len(mock.requests) == sent + 2
    host.set(QUOTE, 403)  # a 403 on a gating route is never answered from a cache: each one reaches the data host
    for _ in range(2):
        with pytest.raises(DataAuthError) as e:
            await svc.rest.stock_latest_quote("AAPL")
        assert e.value.codes == ("DATA_FORBIDDEN_403",)
    assert len(mock.requests) == sent + 4


async def test_the_cached_answer_is_a_503_on_that_api_route_and_reaches_nobody(tmp_path: Path) -> None:
    svc, mock, _ = make_service(tmp_path, Host(news=403))
    assert await svc.gate.probe()
    c = httpx.AsyncClient(transport=httpx.ASGITransport(app=make_app(svc)), base_url="http://md")
    assert (await c.get("/news?symbols=AAPL")).status_code == 503
    sent = len(mock.requests)
    r = await c.get("/news?symbols=AAPL")
    assert r.status_code == 503 and r.json()["error"]["codes"] == ["DATA_ROUTE_FORBIDDEN_403"]
    assert len(mock.requests) == sent
    assert (await c.get("/quote/AAPL")).status_code == 200


async def test_health_shows_a_forbidden_route_as_degraded_until_its_next_200_and_the_gate_stays_ok(
    tmp_path: Path,
) -> None:
    now, host = Now(), Host(actions=403)
    svc, _, _ = make_service(tmp_path, host, rest_now=now)
    assert await svc.gate.probe()

    def checks() -> dict[str, tuple[str, str | None]]:
        return {k["name"]: (k["status"], k["code"]) for k in svc.health()["checks"]}  # health() validates the contract

    assert not [n for n in checks() if n.startswith("route_")]
    with pytest.raises(DataAuthError):
        await svc.rest.corporate_actions({"symbols": "AAPL"})
    seen = checks()
    assert seen["route_corporate_actions"] == ("degraded", "DATA_ROUTE_FORBIDDEN_403")
    assert seen["entitlement"] == ("ok", None) and "route_news" not in seen
    c = httpx.AsyncClient(transport=httpx.ASGITransport(app=make_app(svc)), base_url="http://md")
    r = await c.get("/health")
    assert r.status_code == 200 and r.json()["status"] == "degraded"  # never `down`: the service is not taken out
    now.advance(seconds=300)
    assert "route_corporate_actions" in checks()  # the interval ending is not a recovery: only a 200 is
    await svc.rest.stock_latest_quote("AAPL")
    assert "route_corporate_actions" in checks()  # nor is a 200 on another route
    host.set(ACTIONS, 200)
    await svc.rest.corporate_actions({"symbols": "AAPL"})
    assert not [n for n in checks() if n.startswith("route_")]


async def test_the_health_entry_stays_until_a_200_whatever_else_the_route_answers(tmp_path: Path) -> None:
    from quantdesk_market_data.errors import RateLimited, UpstreamError

    now, host = Now(), Host(news=403)
    svc, mock, _ = make_service(tmp_path, host, rest_now=now)
    assert await svc.gate.probe()
    assert await ask_news(svc) == "DATA_ROUTE_FORBIDDEN_403"

    def entry() -> tuple[str, str | None] | None:
        return {k["name"]: (k["status"], k["code"]) for k in svc.health()["checks"]}.get("route_news")

    for status, error in ((500, UpstreamError), (429, RateLimited)):
        now.advance(seconds=300)  # past the interval: the route is asked again
        mock.set(lambda r, status=status: httpx.Response(status, json={}))  # type: ignore[misc]
        sent = len(mock.requests)
        with pytest.raises(error):
            await svc.rest.news({"symbols": "AAPL"})
        assert len(mock.requests) == sent + 1
        assert entry() == ("degraded", "DATA_ROUTE_FORBIDDEN_403")  # not a 200: the last word is still the 403
    mock.set(Host())
    assert await ask_news(svc) == "ok"
    assert entry() is None


async def test_a_clock_that_steps_backwards_does_not_stretch_the_cache(tmp_path: Path) -> None:
    now = Now()
    svc, mock, _ = make_service(tmp_path, Host(news=403), rest_now=now)
    assert await svc.gate.probe()
    assert await ask_news(svc) == "DATA_ROUTE_FORBIDDEN_403"
    sent = len(mock.requests)
    now.advance(seconds=-1)  # one second before the 403: outside the five minutes that follow it
    assert await ask_news(svc) == "DATA_ROUTE_FORBIDDEN_403"
    assert len(mock.requests) == sent + 1  # asked, not answered from a cache that would now last longer
    now.advance(hours=-6)
    assert await ask_news(svc) == "DATA_ROUTE_FORBIDDEN_403"
    assert len(mock.requests) == sent + 2
    now.advance(seconds=299)  # each 403 starts its own five minutes from the clock as it then reads
    assert await ask_news(svc) == "DATA_ROUTE_FORBIDDEN_403"
    assert len(mock.requests) == sent + 2


async def test_the_route_entries_come_after_every_other_health_check(tmp_path: Path) -> None:
    svc, _, _ = make_service(tmp_path, Host(news=403, actions=403))
    assert await svc.gate.probe()
    plain = [k["name"] for k in svc.health()["checks"]]
    assert await ask_news(svc) == "DATA_ROUTE_FORBIDDEN_403"
    with pytest.raises(DataAuthError):
        await svc.rest.corporate_actions({"symbols": "AAPL"})
    # a reader that shows the first check that is not ok never finds a route entry ahead of the tape's
    assert [k["name"] for k in svc.health()["checks"]] == [*plain, "route_corporate_actions", "route_news"]
    # the tape first: rows lost outrank capacity lost, and capacity lost outranks headroom
    assert plain[-3:] == ["tape", "tape_encoders", "tape_headroom"]
