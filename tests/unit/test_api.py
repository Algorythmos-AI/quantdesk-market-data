"""The internal HTTP API: shapes (docs/api.md), refusals, and what `usable` means."""

from __future__ import annotations

import datetime as dt
import json
from pathlib import Path
from typing import Any

import httpx
import pytest
from quantdesk_core.contracts import errors as contract_errors

from quantdesk_market_data import SERVICE_NAME
from quantdesk_market_data.api import make_app
from quantdesk_market_data.halts import HaltBook
from quantdesk_market_data.service import Service
from tests.helpers import T0, data_handler, iso, make_service, quote_doc


@pytest.fixture
async def served(tmp_path: Path) -> tuple[Service, httpx.AsyncClient]:
    svc, _, _ = make_service(tmp_path)
    assert await svc.gate.probe()
    # coverage since the pre-market baseline: silence means trading
    svc.state.halts.on_subscription(True, True, T0 - dt.timedelta(hours=8))
    client = httpx.AsyncClient(transport=httpx.ASGITransport(app=make_app(svc)), base_url="http://md")
    return svc, client


async def test_quote_shape_and_usable_flag(served: tuple[Service, httpx.AsyncClient]) -> None:
    _, c = served
    r = await c.get("/quote/aapl")
    assert r.status_code == 200 and r.headers["cache-control"] == "no-store"
    d = r.json()
    assert set(d) == {
        "symbol",
        "feed",
        "source",
        "bid",
        "ask",
        "bid_size",
        "ask_size",
        "mid",
        "ts",
        "received_at",
        "age_s",
        "conditions",
        "quality",
        "halt",
        "usable",
        "served_at",
        "bp",
        "ap",
        "t",
    }
    assert d["symbol"] == "AAPL" and d["feed"] == "sip" and d["source"] == "rest"
    assert d["bid"] == 10.0 and d["ask"] == 10.02 and d["mid"] == 10.01 and d["age_s"] == 0.0
    assert d["quality"] == {"ok": True, "codes": []} and d["halt"]["state"] == "trading" and d["usable"] is True


async def test_a_stale_quote_is_served_with_its_reason_and_is_not_usable(tmp_path: Path) -> None:
    old = quote_doc(t=T0 - dt.timedelta(seconds=30))
    svc, _, _ = make_service(tmp_path, data_handler(stock=old))
    await svc.gate.probe()
    svc.state.halts.on_subscription(True, True, T0 - dt.timedelta(hours=8))
    d = await svc.stock_quote("AAPL")
    assert d["quality"]["codes"] == ["QUOTE_STALE"] and d["usable"] is False and d["age_s"] == 30.0


async def test_a_halted_or_unknown_symbol_is_not_usable_even_with_a_fresh_quote(
    served: tuple[Service, httpx.AsyncClient],
) -> None:
    svc, c = served
    svc.state.halts.on_status({"T": "s", "S": "AAPL", "sc": "H", "rc": "T12", "z": "C", "t": iso(T0)}, T0)
    d = (await c.get("/quote/AAPL")).json()
    assert d["quality"]["ok"] and d["halt"]["state"] == "halted" and d["usable"] is False
    svc.state.halts = HaltBook()  # no coverage at all
    d = (await c.get("/quote/MSFT")).json()
    assert (
        d["halt"]["state"] == "unknown" and d["halt"]["why_unknown"] == "HALT_FEED_NOT_COVERED" and d["usable"] is False
    )


async def test_a_market_wide_halt_makes_every_quote_unusable(served: tuple[Service, httpx.AsyncClient]) -> None:
    svc, c = served
    svc.state.halts.on_status({"T": "s", "S": "SPY", "sc": "2", "rc": "1", "z": "B", "t": iso(T0)}, T0)
    d = (await c.get("/quote/MSFT")).json()
    assert d["halt"]["market_wide"]["halted"] and d["usable"] is False


async def test_option_quote_shape_and_underlying_halt(served: tuple[Service, httpx.AsyncClient]) -> None:
    svc, c = served
    d = (await c.get("/option/quote/aapl261218c00200000")).json()
    assert d["symbol"] == "AAPL261218C00200000" and d["feed"] == "opra" and d["bid"] == 1.5 and d["usable"] is True
    svc.state.halts.on_status({"T": "s", "S": "AAPL", "sc": "H", "rc": "T1", "z": "C", "t": iso(T0)}, T0)
    d = (await c.get("/option/quote/AAPL261218C00200000")).json()
    assert (
        d["halt"]["symbol"] == "AAPL" and d["usable"] is False
    )  # an option cannot be traded into its underlying's halt


async def test_halt_shape(served: tuple[Service, httpx.AsyncClient]) -> None:
    svc, c = served
    svc.state.halts.on_luld({"S": "AAPL", "u": 11.0, "d": 9.0, "i": "B", "t": iso(T0)}, T0)
    d = (await c.get("/halt/AAPL")).json()
    assert set(d) == {
        "symbol",
        "state",
        "code",
        "reason",
        "since",
        "quote_only",
        "why_unknown",
        "luld",
        "market_wide",
        "covered",
        "halted",
        "halted_at",
        "resumed_at",
    }
    assert d["state"] == "trading" and d["luld"] == {
        "up": 11.0,
        "down": 9.0,
        "indicator": "B",
        "at": iso(T0).replace("Z", "+00:00"),
    }
    assert d["market_wide"] == {"halted": False, "level": None, "at": None}


async def test_bars_shape_and_split_check(served: tuple[Service, httpx.AsyncClient]) -> None:
    _, c = served
    r = await c.get("/bars", params={"symbol": "AMD", "timeframe": "1Day", "start": "2026-11-01", "end": "2026-11-30"})
    d = r.json()
    assert r.status_code == 200 and d["feed"] == "sip" and d["adjustment"] == "split"
    assert d["bars"][0]["c"] == 10.5 and d["quality"] == {"ok": True, "codes": []}
    assert (await c.get("/bars", params={"symbol": "AMD"})).status_code == 400
    bad = await c.get(
        "/bars", params={"symbol": "AMD", "timeframe": "1Day", "start": "a", "end": "b", "adjustment": "weird"}
    )
    assert bad.status_code == 400 and bad.json()["error"]["codes"] == ["BAD_REQUEST"]


async def test_intraday_bars_whose_gap_check_could_not_run_are_not_clean(
    served: tuple[Service, httpx.AsyncClient],
) -> None:
    svc, _ = served
    args = ("AMD", "1Min", "2026-11-30", "2026-11-30")
    d = await svc.bars(*args)  # a loaded calendar covering the day: the check ran
    assert "BARS_GAP_UNCHECKED" not in d["quality"]["codes"]
    real = svc.calendar.calendar
    assert real is not None
    svc.calendar.calendar = None  # the gap check alone (the route gate refuses before this is reachable)
    notes: list[str] = []
    assert svc._gap_codes(d["bars"], 1, notes) == ["BARS_GAP_UNCHECKED"]
    assert notes == ["GAP_CHECK_SKIPPED_NO_CALENDAR"]
    from quantdesk_core.clock import Calendar

    svc.calendar.calendar = Calendar([], dt.date(2026, 1, 1), dt.date(2026, 6, 1))  # does not cover the bars' day
    d = await svc.bars(*args)
    assert d["quality"]["ok"] is False and "BARS_GAP_UNCHECKED" in d["quality"]["codes"]
    assert "GAP_CHECK_SKIPPED_DAY_NOT_COVERED" in d["notes"]


async def test_budget_entitlement_and_health_need_no_entitlement_and_have_their_shapes(tmp_path: Path) -> None:
    svc, _, _ = make_service(tmp_path, data_handler(sip_status=403))
    await svc.gate.probe()
    c = httpx.AsyncClient(transport=httpx.ASGITransport(app=make_app(svc)), base_url="http://md")
    e = (await c.get("/entitlement")).json()
    assert e["ok"] is False and e["sip"]["status"] == 403 and e["opra"]["status"] == 200
    b = (await c.get("/budget")).json()
    assert {
        "rate_per_min",
        "default_per_min",
        "burst",
        "tokens",
        "used_last_min",
        "halvings",
        "cooldown_s",
        "last_rate_headers",
        "requests_sent",
    } <= set(b)
    h = await c.get("/health")
    assert h.status_code == 503 and h.json()["status"] == "down"  # entitlement is down


async def test_every_data_route_refuses_with_503_and_a_code_when_the_entitlement_is_not_proven(tmp_path: Path) -> None:
    svc, mock, _ = make_service(tmp_path, data_handler(sip_status=403))
    await svc.gate.probe()
    n = len(mock.requests)
    c = httpx.AsyncClient(transport=httpx.ASGITransport(app=make_app(svc)), base_url="http://md")
    for url in (
        "/quote/AAPL",
        "/option/quote/AAPL261218C00200000",
        "/halt/AAPL",
        "/calendar",
        "/bars?symbol=A&timeframe=1Day&start=a&end=b",
    ):
        r = await c.get(url)
        assert r.status_code == 503 and r.json()["error"]["codes"] == ["ENTITLEMENT_NOT_VERIFIED"], url
    assert len(mock.requests) == n  # nothing went upstream


async def test_a_429_upstream_is_a_503_with_retry_after(tmp_path: Path) -> None:
    def handler(r: httpx.Request) -> httpx.Response:
        return data_handler()(r) if "SPY" in r.url.path else httpx.Response(429)

    svc, _, pages = make_service(tmp_path, handler)
    await svc.gate.probe()
    c = httpx.AsyncClient(transport=httpx.ASGITransport(app=make_app(svc)), base_url="http://md")
    r = await c.get("/quote/AAPL")
    assert r.status_code == 503 and r.headers["retry-after"] == "30" and r.json()["error"]["codes"] == ["REST_429"]
    assert svc.budget.rate_per_minute == 500 and "md-rest-429-1" in pages.fired_keys()


@pytest.mark.parametrize(
    "url", ["/quote/not a symbol", "/quote/TOOLONGSYMBOLX", "/option/quote/AAPL", "/halt/12", "/calendar?start=nope"]
)
async def test_bad_inputs_are_400(served: tuple[Service, httpx.AsyncClient], url: str) -> None:
    _, c = served
    r = await c.get(url)
    assert r.status_code == 400 and r.json()["error"]["codes"] == ["BAD_REQUEST"]


async def test_unknown_routes_are_404(served: tuple[Service, httpx.AsyncClient]) -> None:
    _, c = served
    assert (await c.get("/orders")).status_code == 404


async def test_health_validates_against_the_vendored_health_contract(served: tuple[Service, httpx.AsyncClient]) -> None:
    _, c = served
    doc: Any = (await c.get("/health")).json()
    assert contract_errors("health", doc) == []
    assert doc["service"] == SERVICE_NAME and doc["schema"] == "quantdesk/health@1"
    assert len(doc["contracts_sha256"]) == 64
    names = {k["name"]: k["status"] for k in doc["checks"]}
    assert names["entitlement"] == "ok" and names["calendar"] == "ok"
    assert doc["status"] == "ok"


async def test_health_carries_the_loop_lag_in_headers_and_never_in_the_contract_body(
    served: tuple[Service, httpx.AsyncClient],
) -> None:
    svc, c = served
    svc.lag.observe(0.25)
    svc.lag.observe(1.5)
    r = await c.get("/health")
    assert r.headers["x-qd-loop-lag-max-ms"] == "1500" and r.headers["x-qd-loop-lag-p99-ms"] == "1510"
    assert "lag" not in json.dumps(r.json()) and contract_errors("health", r.json()) == []
    assert r.status_code == 200  # lag never changes the status


async def test_arrival_appends_the_quote_row_under_the_engine_and_date(
    served: tuple[Service, httpx.AsyncClient],
) -> None:
    svc, c = served
    iid = "qd-gap_hunter-20261130-0123456789abcdef"
    r = await c.post("/arrival", json={"intent_id": iid, "symbol": "aapl"})
    d = r.json()
    assert r.status_code == 200 and (d["intent_id"], d["bid"], d["ask"]) == (iid, 10.0, 10.02) and d["usable"] is True
    r2 = await c.post("/arrival", json={"intent_id": iid, "occ": "AAPL261218C00200000"})
    assert r2.json()["bid"] == 1.5
    lines = (svc.settings.arrivals_root / "gap_hunter" / "2026-11-30.jsonl").read_text().splitlines()
    import json

    assert [set(json.loads(x)) for x in lines] == [{"intent_id", "bid", "ask", "ts"}] * 2


async def test_arrival_refuses_bad_bodies_and_bad_ids_and_an_unproven_entitlement(
    served: tuple[Service, httpx.AsyncClient], tmp_path: Path
) -> None:
    _, c = served
    good = "qd-gap_hunter-20261130-0123456789abcdef"
    for body in (
        {},
        {"intent_id": good},
        {"intent_id": good, "symbol": "A", "occ": "AAPL261218C00200000"},
        {"intent_id": "nope", "symbol": "A"},
        {"intent_id": 5, "symbol": "A"},
    ):
        assert (await c.post("/arrival", json=body)).status_code == 400, body
    assert (await c.get("/arrival")).status_code == 405
    s2, _, _ = make_service(tmp_path / "x", data_handler(sip_status=403))
    await s2.gate.probe()
    c2 = httpx.AsyncClient(transport=httpx.ASGITransport(app=make_app(s2)), base_url="http://md")
    r = await c2.post("/arrival", json={"intent_id": good, "symbol": "AAPL"})
    assert r.status_code == 503 and not list((tmp_path / "x").rglob("*.jsonl"))
