"""The routes the options clone reads: chain, contracts relay, snapshots, corporate actions, news, bars(symbols), the
x-qd-feed stamp, calendar days and broker_time."""

from __future__ import annotations

import datetime as dt
from pathlib import Path
from typing import Any

import httpx
import pytest

from quantdesk_market_data.api import make_app
from quantdesk_market_data.relay import Relay, clock_url_of
from quantdesk_market_data.service import CHAIN_EXPIRY_SPAN_MAX_DAYS, Service
from tests.helpers import T0, MockData, data_handler, iso, make_service, quote_doc
from tests.unit.test_calendar import rows

OCC = "AAPL261218C00200000"


def chain_doc(t: dt.datetime = T0, bid: float = 1.0, ask: float = 1.1) -> dict[str, Any]:
    return {
        "snapshots": {OCC: {"latestQuote": quote_doc(bid, ask, t), "greeks": {"delta": 0.5}}},
        "next_page_token": "p2",
    }


class Rig:
    def __init__(self, svc: Service, c: httpx.AsyncClient, mock: MockData) -> None:
        self.svc, self.c, self.mock = svc, c, mock

    def last(self) -> httpx.Request:
        return self.mock.requests[-1]


async def rig(tmp_path: Path, extra: Any = None, relay: Relay | None = None) -> Rig:
    def handler(r: httpx.Request) -> httpx.Response:
        if extra is not None:
            got: httpx.Response | None = extra(r)
            if got is not None:
                return got
        return data_handler()(r)

    svc, mock, _ = make_service(tmp_path, handler)
    svc.relay = relay
    await svc.gate.probe()
    svc.state.halts.on_subscription(True, True, T0 - dt.timedelta(hours=8))
    return Rig(svc, httpx.AsyncClient(transport=httpx.ASGITransport(app=make_app(svc)), base_url="http://md"), mock)


async def test_alpacas_own_parameter_names_are_accepted_too(tmp_path: Path) -> None:
    """The pipeline jobs keep the broker API's names (`expiration_date`, `strike_price_gte`)."""
    r = await rig(tmp_path)
    await r.c.get(
        "/option/chain/AAPL", params={"expiration_date": "2026-12-18", "strike_price_gte": "100", "type": "put"}
    )
    p = r.last().url.params
    assert (p["expiration_date"], p["strike_price_gte"], p["type"]) == ("2026-12-18", "100.0", "put")


async def test_chain_is_opra_only_passes_alpacas_params_pages_and_flags_bad_quotes(tmp_path: Path) -> None:
    stale = chain_doc(t=T0 - dt.timedelta(seconds=60))
    r = await rig(tmp_path, lambda q: httpx.Response(200, json=stale) if "snapshots/AAPL" in q.url.path else None)
    resp = await r.c.get(
        "/option/chain/aapl",
        params={"expiry": "2026-12-18", "strike_min": "190", "strike_max": "210", "type": "call", "page_token": "p1"},
    )
    d = resp.json()
    p = r.last().url.params
    assert resp.status_code == 200 and resp.headers["x-qd-feed"] == "opra"
    assert (
        p["feed"],
        p["expiration_date"],
        p["strike_price_gte"],
        p["strike_price_lte"],
        p["type"],
        p["page_token"],
    ) == ("opra", "2026-12-18", "190.0", "210.0", "call", "p1")
    assert d["snapshots"][OCC]["greeks"]["delta"] == 0.5 and d["next_page_token"] == "p2"  # Alpaca's body, untouched
    assert d["quality_failures"] == {OCC: ["QUOTE_STALE"]}


async def test_chain_refuses_bad_inputs_and_an_unproven_entitlement(tmp_path: Path) -> None:
    r = await rig(tmp_path)
    for q in ("expiry=soon", "strike_min=abc", "strike_min=-1", "type=straddle", "strike_max=nan"):
        assert (await r.c.get(f"/option/chain/AAPL?{q}")).status_code == 400, q
    svc, _, _ = make_service(tmp_path / "x", data_handler(opra_status=403))
    await svc.gate.probe()
    c = httpx.AsyncClient(transport=httpx.ASGITransport(app=make_app(svc)), base_url="http://md")
    assert (await c.get("/option/chain/AAPL")).status_code == 503


def chain_ok(q: httpx.Request) -> httpx.Response | None:
    return httpx.Response(200, json=chain_doc()) if "snapshots/AAPL" in q.url.path else None


async def test_chain_passes_an_expiry_range_upstream(tmp_path: Path) -> None:
    """The radar-select job names `expiration_date_gte` / `_lte`; dropped, every listed expiry came back and the job's
    chain request and time budgets ran out (`chain_unavailable`). Both names, Alpaca's and the short ones, are read."""
    r = await rig(tmp_path, chain_ok)
    for lo, hi in (("expiration_date_gte", "expiration_date_lte"), ("expiry_gte", "expiry_lte")):
        resp = await r.c.get(
            "/option/chain/AAPL", params={lo: "2026-12-18", hi: "2026-12-25", "strike_price_gte": "190", "limit": 1000}
        )
        p = r.last().url.params
        assert resp.status_code == 200, (lo, resp.text)
        assert (p["expiration_date_gte"], p["expiration_date_lte"], p["feed"]) == ("2026-12-18", "2026-12-25", "opra")
        assert "expiration_date" not in p


async def test_chain_single_expiry_is_unchanged_and_sends_no_range(tmp_path: Path) -> None:
    r = await rig(tmp_path, chain_ok)
    for name in ("expiry", "expiration_date"):
        assert (await r.c.get("/option/chain/AAPL", params={name: "2026-12-18"})).status_code == 200
        p = r.last().url.params
        assert p["expiration_date"] == "2026-12-18"
        assert "expiration_date_gte" not in p and "expiration_date_lte" not in p


async def test_chain_range_at_the_span_bound_is_served(tmp_path: Path) -> None:
    r = await rig(tmp_path, chain_ok)
    lo = dt.date(2026, 12, 18)
    for days in (0, 7, CHAIN_EXPIRY_SPAN_MAX_DAYS):
        hi = (lo + dt.timedelta(days=days)).isoformat()
        q = {"expiration_date_gte": lo.isoformat(), "expiration_date_lte": hi}
        assert (await r.c.get("/option/chain/AAPL", params=q)).status_code == 200, days
        assert r.last().url.params["expiration_date_lte"] == hi


async def test_chain_refuses_a_bad_expiry_range_before_any_request(tmp_path: Path) -> None:
    r = await rig(tmp_path)
    wide = (dt.date(2026, 12, 18) + dt.timedelta(days=CHAIN_EXPIRY_SPAN_MAX_DAYS + 1)).isoformat()
    for q in (
        "expiration_date_gte=2026-12-25&expiration_date_lte=2026-12-18",  # reversed
        f"expiration_date_gte=2026-12-18&expiration_date_lte={wide}",  # too wide
        "expiration_date_gte=soon&expiration_date_lte=2026-12-18",
        "expiry_gte=2026-12-18&expiry_lte=2026-13-01",
        "expiration_date_gte=2026-12-18",  # one-sided: unbounded
        "expiry_lte=2026-12-18",
    ):
        before = len(r.mock.requests)
        resp = await r.c.get(f"/option/chain/AAPL?{q}")
        assert resp.status_code == 400 and resp.json()["error"]["codes"] == ["BAD_REQUEST"], q
        assert len(r.mock.requests) == before, q  # no budget token, no upstream call


async def test_chain_refuses_one_expiry_and_a_range_together(tmp_path: Path) -> None:
    r = await rig(tmp_path)
    for q in (
        "expiry=2026-12-18&expiration_date_gte=2026-12-18&expiration_date_lte=2026-12-25",
        "expiry=2026-12-18&expiration_date_lte=2026-12-25",
        "expiration_date=2026-12-18&expiry_gte=2026-12-11&expiry_lte=2026-12-18",
        "expiration_date=2026-12-18&expiry_gte=2026-12-11",
    ):
        before = len(r.mock.requests)
        resp = await r.c.get(f"/option/chain/AAPL?{q}")
        assert resp.status_code == 400 and "not both" in resp.json()["error"]["detail"], q
        assert len(r.mock.requests) == before, q


async def test_chain_two_ranges_are_two_upstream_requests(tmp_path: Path) -> None:
    """Nothing caches a chain page: each range is its own upstream call, never another range's answer."""
    r = await rig(tmp_path, chain_ok)
    seen = []
    for lo, hi in (("2026-12-18", "2026-12-25"), ("2027-01-15", "2027-01-22"), ("2026-12-18", "2026-12-25")):
        before = len(r.mock.requests)
        await r.c.get("/option/chain/AAPL", params={"expiration_date_gte": lo, "expiration_date_lte": hi})
        assert len(r.mock.requests) == before + 1
        p = r.last().url.params
        seen.append((p["expiration_date_gte"], p["expiration_date_lte"]))
    assert seen == [("2026-12-18", "2026-12-25"), ("2027-01-15", "2027-01-22"), ("2026-12-18", "2026-12-25")]


async def test_contracts_is_503_contracts_unavailable_when_no_relay(tmp_path: Path) -> None:
    r = await rig(tmp_path)
    resp = await r.c.get("/option/contracts/AAPL?expiry=2026-12-18")
    assert resp.status_code == 503 and resp.json()["error"]["codes"] == ["CONTRACTS_UNAVAILABLE"]
    assert not [x for x in r.mock.requests if "contracts" in x.url.path]  # the trading host is never reached


async def test_contracts_come_from_the_internal_relay_with_no_credential(tmp_path: Path) -> None:
    seen: list[httpx.Request] = []

    def relay_handler(q: httpx.Request) -> httpx.Response:
        seen.append(q)
        page2 = q.url.params.get("page_token") == "n2"
        body = {
            "option_contracts": [{"symbol": OCC, "open_interest": "120", "open_interest_date": "2026-11-27"}],
            "next_page_token": None if page2 else "n2",
        }
        if page2:
            body["option_contracts"] = [
                {"symbol": "AAPL261218P00200000", "open_interest": "7", "open_interest_date": "2026-11-30"},
                {"symbol": "bad", "open_interest": "1"},
            ]
        return httpx.Response(200, json=body)

    relay = Relay(
        "http://execution:8000/option/contracts/{root}",
        None,
        internal_hosts=["execution"],
        client=httpx.AsyncClient(transport=httpx.MockTransport(relay_handler)),
    )
    r = await rig(tmp_path, relay=relay)
    d = (
        await r.c.get(
            "/option/contracts/AAPL",
            params={"expiry": "2026-12-18", "type": "call", "strike_gte": "190", "last": "2026-11-27"},
        )
    ).json()
    q = seen[0].url.params
    assert seen[0].url.path == "/option/contracts/AAPL" and "underlying_symbols" not in q  # the root is in the path
    assert (
        q["expiration_date_gte"],
        q["expiration_date_lte"],
        q["type"],
        q["strike_price_gte"],
    ) == ("2026-12-18", "2026-12-18", "call", "190.0")
    assert d["open_interest"] == {OCC: 120.0}  # the put's figure is dated after `last`; the unreadable row is dropped
    assert len(d["contracts"]) == 3 and len(seen) == 2
    assert not [k for k in seen[0].headers if "apca" in k.lower() or k.lower() == "authorization"]


async def test_a_dead_or_refusing_relay_is_contracts_unavailable() -> None:
    for handler in (lambda q: httpx.Response(500), lambda q: (_ for _ in ()).throw(httpx.ConnectError("x"))):
        relay = Relay(
            "http://execution:8000/c/{root}",
            None,
            internal_hosts=["execution"],
            client=httpx.AsyncClient(transport=httpx.MockTransport(handler)),
        )
        from quantdesk_market_data.relay import ContractsUnavailable

        with pytest.raises(ContractsUnavailable):
            await relay.contracts("AAPL", {})


def test_the_relay_urls_follow_the_internal_host_rule() -> None:
    assert clock_url_of("http://execution:8000/calendar") == "http://execution:8000/clock"
    assert clock_url_of(None) is None
    with pytest.raises(ValueError, match="https"):
        Relay("http://elsewhere:8000/c", None, internal_hosts=["execution"])


async def test_snapshots_corporate_actions_and_news_are_guarded_passthroughs(tmp_path: Path) -> None:
    def extra(q: httpx.Request) -> httpx.Response | None:
        if q.url.path == "/v2/stocks/snapshots":
            return httpx.Response(200, json={"AAPL": {"latestQuote": {}}})
        if q.url.path == "/v1/corporate-actions":
            return httpx.Response(200, json={"corporate_actions": {"forward_splits": []}, "next_page_token": None})
        if q.url.path == "/v1beta1/news":
            return httpx.Response(200, json={"news": [{"id": 1}], "next_page_token": None})
        return None

    r = await rig(tmp_path, extra)
    s = await r.c.get("/snapshots?symbols=aapl,msft")
    assert s.status_code == 200 and s.headers["x-qd-feed"] == "sip" and "AAPL" in s.json()
    assert r.last().url.params["feed"] == "sip" and r.last().url.params["symbols"] == "AAPL,MSFT"
    ca = await r.c.get("/corporate_actions?symbols=AAPL&start=2026-01-01&end=2026-11-30")
    assert ca.status_code == 200 and "x-qd-feed" not in ca.headers and "corporate_actions" in ca.json()
    assert r.last().url.params["start"] == "2026-01-01"
    n = await r.c.get("/news?symbols=AAPL&start=2026-11-01&end=2026-11-30T00:00:00Z&limit=5")
    assert n.status_code == 200 and n.json()["news"] == [{"id": 1}]
    p = r.last().url.params
    assert (p["limit"], p["include_content"], p["start"], p["end"]) == (
        "5",
        "false",
        "2026-11-01",
        "2026-11-30T00:00:00Z",
    )
    for bad in (
        "/snapshots",
        "/snapshots?symbols=not a sym",
        "/corporate_actions?symbols=A&start=x",
        "/news?symbols=A&limit=500",
        "/news",
    ):
        assert (await r.c.get(bad)).status_code == 400, bad


async def test_news_headlines_never_reach_a_log_or_the_tape(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    r = await rig(
        tmp_path,
        lambda q: (
            httpx.Response(200, json={"news": [{"headline": "SECRET HEADLINE"}]})
            if q.url.path == "/v1beta1/news"
            else None
        ),
    )
    await r.c.get("/news?symbols=AAPL")
    assert "SECRET HEADLINE" not in caplog.text
    assert not list((tmp_path / "tape").rglob("*")) or "SECRET HEADLINE" not in "".join(
        p.read_text(errors="ignore") for p in (tmp_path / "tape").rglob("*") if p.is_file()
    )


async def test_the_feed_stamp_is_on_every_sip_and_opra_answer_and_names_the_right_feed(tmp_path: Path) -> None:
    r = await rig(tmp_path)
    expect = {
        "/quote/AAPL": "sip",
        f"/option/quote/{OCC}": "opra",
        "/halt/AAPL": "sip",
        "/bars?symbol=AMD&timeframe=1Day&start=2026-11-01&end=2026-11-30": "sip",
        "/bars?symbols=AMD&timeframe=1Day&start=2026-11-01&end=2026-11-30": "sip",
    }
    for url, feed in expect.items():
        resp = await r.c.get(url)
        assert resp.status_code == 200 and resp.headers["x-qd-feed"] == feed, url
    assert "x-qd-feed" not in (await r.c.get("/budget")).headers


async def test_bars_with_symbols_is_the_clones_shape(tmp_path: Path) -> None:
    r = await rig(tmp_path)
    d = (await r.c.get("/bars?symbols=AMD&timeframe=1Min&start=2026-11-30T14:30:00Z&end=2026-11-30T15:00:00Z")).json()
    assert set(d["bars"]) == {"AMD"} and d["bars"]["AMD"][0]["c"] == 10.5 and d["next_page_token"] is None
    assert (
        d["adjustment"] == "raw" and r.last().url.params["adjustment"] == "raw" and r.last().url.params["feed"] == "sip"
    )
    assert (await r.c.get("/bars?symbols=A&timeframe=1Day&start=a&end=b&adjustment=all")).status_code == 400


async def test_multi_symbol_bars_are_gap_checked_per_symbol(tmp_path: Path) -> None:
    def minute(h: int, m: int) -> dict[str, object]:
        return {"t": f"2026-11-30T{h}:{m:02d}:00Z", "o": 1, "h": 1, "l": 1, "c": 1, "v": 1, "n": 1, "vw": 1}

    full = [minute(14, 30 + i) for i in range(30)]
    holey = [minute(14, 30)] + [minute(14, 40 + i) for i in range(20)]  # 9 consecutive minutes missing
    r = await rig(tmp_path)
    inner = r.svc.rest._client

    def handler(q: httpx.Request) -> httpx.Response:
        if q.url.path == "/v2/stocks/bars":
            return httpx.Response(200, json={"bars": {"AAA": full, "BBB": holey}, "next_page_token": None})
        return httpx.Response(404)

    r.svc.rest._client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    url = "/bars?symbols=AAA,BBB&timeframe=1Min&start=2026-11-30T14:30:00Z&end=2026-11-30T15:30:00Z"
    d = (await r.c.get(url)).json()
    assert d["quality"]["symbols"] == {"AAA": {"ok": True, "codes": []}, "BBB": {"ok": False, "codes": ["BARS_GAP"]}}
    assert d["quality"]["ok"] is False and d["quality"]["codes"] == ["BARS_GAP"]
    from quantdesk_core.clock import Calendar

    r.svc.calendar.calendar = Calendar([], dt.date(2026, 1, 1), dt.date(2026, 6, 1))  # no coverage of the day
    unchecked = await r.svc.bars_multi("AAA,BBB", "1Min", "2026-11-30T14:30:00Z", "2026-11-30T15:30:00Z")
    assert unchecked["quality"]["ok"] is False
    assert all(v["codes"] == ["BARS_GAP_UNCHECKED"] for v in unchecked["quality"]["symbols"].values())
    assert "GAP_CHECK_SKIPPED_DAY_NOT_COVERED" in unchecked["notes"]
    r.svc.rest._client = inner


async def test_quote_halt_option_quote_and_calendar_carry_the_clones_fields(tmp_path: Path) -> None:
    store = rows()
    cal_mock = MockData(lambda q: httpx.Response(200, json=store))
    clock = httpx.AsyncClient(
        transport=httpx.MockTransport(lambda q: httpx.Response(200, json={"timestamp": "2026-11-30T10:00:01-05:00"}))
    )
    relay = Relay(None, "http://execution:8000/clock", internal_hosts=["execution"], client=clock)
    r = await rig(tmp_path, relay=relay)
    q = (await r.c.get("/quote/AAPL")).json()
    assert (q["bp"], q["ap"], q["t"]) == (10.0, 10.02, iso(T0).replace("Z", "+00:00"))
    oq = (await r.c.get(f"/option/quote/{OCC}")).json()
    assert oq["snapshots"][OCC]["latestQuote"]["bp"] == 1.5
    h = (await r.c.get("/halt/AAPL")).json()
    assert h["halted"] is False and h["halted_at"] is None
    r.svc.state.halts.on_status({"T": "s", "S": "AAPL", "sc": "H", "rc": "T1", "z": "C", "t": iso(T0)}, T0)
    h = (await r.c.get("/halt/AAPL")).json()
    assert h["halted"] is True and h["halted_at"] == iso(T0).replace("Z", "+00:00")
    r.svc.state.halts.on_status({"T": "s", "S": "AAPL", "sc": "T", "rc": "R", "z": "C", "t": iso(T0)}, T0)
    h = (await r.c.get("/halt/AAPL")).json()
    assert h["halted"] is False and h["resumed_at"] == iso(T0).replace("Z", "+00:00")
    r.svc.state.halts.on_disconnect()
    assert (await r.c.get("/halt/ZZZ")).json()["halted"] is True  # unknown is not "not halted"
    # a calendar from the internal relay, then the clones's fields
    from quantdesk_market_data.calendar_source import CalendarStore

    r.svc.calendar = CalendarStore(
        tmp_path / "c.json",
        "http://execution:8000/calendar",
        internal_hosts=["execution"],
        client=cal_mock.client,
        now=lambda: T0,
    )
    assert await r.svc.calendar.refresh()
    c = (await r.c.get("/calendar?start=2026-12-23&end=2026-12-28")).json()
    assert c["days"] == [
        {"date": "2026-12-23", "open": "09:30", "close": "16:00"},
        {"date": "2026-12-24", "open": "09:30", "close": "13:00"},
        {"date": "2026-12-28", "open": "09:30", "close": "16:00"},
    ]
    assert (
        (c["start"], c["end"]) == ("2026-12-23", "2026-12-28")
        and c["as_of"]
        and c["broker_time"] == "2026-11-30T15:00:01+00:00"
    )
    r.svc.relay = None
    assert (await r.c.get("/calendar?start=2026-12-23&end=2026-12-28")).json()["broker_time"] is None


async def test_assets_come_from_the_relay_are_cached_for_the_day_and_filtered(tmp_path: Path) -> None:
    calls: list[httpx.Request] = []

    def handler(q: httpx.Request) -> httpx.Response:
        calls.append(q)
        return httpx.Response(
            200,
            json=[
                {"symbol": "AAPL", "exchange": "NASDAQ", "tradable": True, "status": "active"},
                {"symbol": "XYZ", "exchange": "NASDAQ", "tradable": False},
                {"nope": 1},
            ],
        )

    relay = Relay(
        None,
        None,
        assets_url="http://execution:8000/assets",
        internal_hosts=["execution"],
        client=httpx.AsyncClient(transport=httpx.MockTransport(handler)),
    )
    r = await rig(tmp_path, relay=relay)
    d = (await r.c.get("/assets?exchange=nasdaq")).json()
    q = calls[0].url.params
    assert (q["status"], q["asset_class"], q["exchange"]) == ("active", "us_equity", "NASDAQ")
    assert (
        [a["symbol"] for a in d["assets"]] == ["AAPL", "XYZ"]
        and d["cached"] is False
        and d["session_day"] == "2026-11-30"
    )
    assert not [k for k in calls[0].headers if "apca" in k.lower() or k.lower() == "authorization"]
    t = (await r.c.get("/assets?exchange=NASDAQ&tradable=true")).json()
    assert (
        [a["symbol"] for a in t["assets"]] == ["AAPL"] and t["cached"] is True and len(calls) == 1
    )  # served from /data
    r.svc.relay = None
    assert (await r.c.get("/assets?exchange=NASDAQ")).status_code == 200  # still today's cache, no relay needed
    other = await r.c.get("/assets?exchange=NYSE")
    assert other.status_code == 503 and other.json()["error"]["codes"] == ["ASSETS_UNAVAILABLE"]


async def test_assets_refuse_bad_inputs_and_an_unavailable_relay(tmp_path: Path) -> None:
    r = await rig(tmp_path)
    miss = await r.c.get("/assets")
    assert miss.status_code == 503 and miss.json()["error"]["codes"] == ["ASSETS_UNAVAILABLE"]
    for bad in ("status=gone", "asset_class=bonds", "exchange=NY$E", "tradable=maybe"):
        assert (await r.c.get(f"/assets?{bad}")).status_code == 400, bad
    down = Relay(
        None,
        None,
        assets_url="http://execution:8000/assets",
        internal_hosts=["execution"],
        client=httpx.AsyncClient(transport=httpx.MockTransport(lambda q: httpx.Response(502))),
    )
    r.svc.relay = down
    assert (await r.c.get("/assets")).status_code == 503
    with pytest.raises(ValueError, match="https"):
        Relay(None, None, assets_url="http://elsewhere/assets", internal_hosts=["execution"])
