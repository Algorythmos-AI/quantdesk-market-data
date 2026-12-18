"""P2: the calendar: degraded state, the fixed recording window, the P2 subscriptions, the pings and the report."""

from __future__ import annotations

import asyncio
import datetime as dt
import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

import httpx
import pytest
from quantdesk_core.contracts import errors as contract_errors
from quantdesk_core.errors import FailClosedError

import quantdesk_market_data.window as window_mod
from quantdesk_market_data import __main__ as entry
from quantdesk_market_data import pings
from quantdesk_market_data.api import make_app
from quantdesk_market_data.ledger import Ledger
from quantdesk_market_data.p2 import P2Subscriber
from quantdesk_market_data.p2_report import report, unknown_rows
from quantdesk_market_data.service import Service
from quantdesk_market_data.settings import DEFAULT_P2_SYMBOLS, Settings
from quantdesk_market_data.tape import MANIFEST, TapeRecorder
from quantdesk_market_data.window import recording_window
from tests.helpers import T0, MockData, data_handler, make_rest, make_service
from tests.unit.test_calendar import rows

DATA_ROUTES = [
    "/quote/AAPL",
    "/option/quote/AAPL261218C00200000",
    "/bars?symbol=AAPL&timeframe=1Day&start=2026-11-01&end=2026-11-20",
    "/bars?symbols=AAPL&timeframe=1Day&start=2026-11-01&end=2026-11-20",
    "/snapshots?symbols=AAPL",
    "/option/chain/AAPL",
    "/halt/AAPL",
    "/news?symbols=AAPL",
    "/corporate_actions?symbols=AAPL",
    "/assets",
    "/option/contracts/AAPL",
    "/calendar",
]


async def served(tmp_path: Path, calendar: bool) -> tuple[Service, MockData, httpx.AsyncClient]:
    svc, mock, _ = make_service(tmp_path, calendar=calendar)
    assert await svc.gate.probe()
    svc.state.halts.on_subscription(True, True, T0 - dt.timedelta(hours=8))
    return svc, mock, httpx.AsyncClient(transport=httpx.ASGITransport(app=make_app(svc)), base_url="http://md")


# ---- (1) the degraded state ----
@pytest.mark.parametrize("url", DATA_ROUTES)
async def test_while_degraded_no_data_route_serves_anything_and_nothing_is_fetched(tmp_path: Path, url: str) -> None:
    svc, mock, c = await served(tmp_path, calendar=False)
    sent = len(mock.requests)
    r = await c.get(url)
    assert r.status_code == 503 and r.json()["error"]["codes"] == ["CALENDAR_UNAVAILABLE"]
    assert len(mock.requests) == sent  # refused before any upstream request
    assert svc.calendar_degraded


async def test_while_degraded_arrival_writes_nothing(tmp_path: Path) -> None:
    svc, _, c = await served(tmp_path, calendar=False)
    r = await c.post("/arrival", json={"intent_id": "qd-gap_hunter-20261130-0123456789abcdef", "symbol": "AAPL"})
    assert r.status_code == 503 and not svc.settings.arrivals_root.exists()


async def test_while_degraded_entitlement_budget_and_health_run_normally(tmp_path: Path) -> None:
    _, _, c = await served(tmp_path, calendar=False)
    assert (await c.get("/entitlement")).json()["ok"] is True
    assert (await c.get("/budget")).status_code == 200
    assert (await c.get("/health")).status_code == 200


async def test_with_a_real_calendar_the_data_routes_serve(tmp_path: Path) -> None:
    _, _, c = await served(tmp_path, calendar=True)
    assert (await c.get("/quote/AAPL")).status_code == 200
    assert (await c.get("/calendar?start=2026-11-30&end=2026-12-02")).status_code == 200


async def test_entitlement_is_refused_before_the_calendar(tmp_path: Path) -> None:
    svc, _, _ = make_service(tmp_path, calendar=False)  # gate never probed
    c = httpx.AsyncClient(transport=httpx.ASGITransport(app=make_app(svc)), base_url="http://md")
    assert (await c.get("/quote/AAPL")).json()["error"]["codes"] == ["ENTITLEMENT_NOT_VERIFIED"]


# ---- (2) health ----
async def test_degraded_health_is_degraded_not_down_with_the_calendar_check_down(tmp_path: Path) -> None:
    svc, _, c = await served(tmp_path, calendar=False)
    r = await c.get("/health")
    doc = r.json()
    names = {k["name"]: (k["status"], k["code"]) for k in doc["checks"]}
    assert r.status_code == 200 and doc["status"] == "degraded" and contract_errors("health", doc) == []
    assert names["calendar"] == ("down", "CALENDAR_UNAVAILABLE")
    assert names["recording_window"][0] == "degraded" and names["entitlement"] == ("ok", None)
    assert svc.heartbeat_doc()["status"] == "degraded"  # the heartbeat carries the same document


async def test_another_down_check_still_makes_the_service_down(tmp_path: Path) -> None:
    svc, _, c = await served(tmp_path, calendar=False)
    svc.gate.lost()
    r = await c.get("/health")
    assert r.status_code == 503 and r.json()["status"] == "down"


# ---- the fixed window ----
def test_the_fixed_window_is_0400_2000_new_york_on_every_date_weekends_included() -> None:
    sat = dt.date(2026, 12, 5)
    w = recording_window(sat, None)
    assert w is not None and w.source == "fixed" and w.minutes == 960
    assert w.start.astimezone(dt.UTC).hour == 9 and w.end.astimezone(dt.UTC).hour == 1  # 04:00 and 20:00 EST


def test_the_fixed_window_is_never_used_once_a_real_calendar_is_loaded(monkeypatch: pytest.MonkeyPatch) -> None:
    from quantdesk_core.clock import Calendar

    cal = Calendar(rows(dt.date(2026, 11, 20), dt.date(2027, 1, 20)), dt.date(2026, 11, 20), dt.date(2027, 1, 20))

    def boom(day: dt.date) -> Any:
        raise AssertionError("the fixed window was used with a real calendar")

    monkeypatch.setattr(window_mod, "fixed_window", boom)
    w = recording_window(dt.date(2026, 12, 24), cal)  # an early close
    assert w is not None and w.source == "calendar" and w.minutes == 780  # 04:00 to 17:00
    assert recording_window(dt.date(2026, 12, 25), cal) is None  # a holiday: closed, not guessed
    assert recording_window(dt.date(2026, 12, 26), cal) is None  # a Saturday inside the range
    assert recording_window(dt.date(2030, 1, 4), cal) is None  # not covered: nothing is guessed


async def test_a_calendar_arriving_switches_the_service_off_the_fixed_window(tmp_path: Path) -> None:
    svc, _, _ = make_service(tmp_path, calendar=False)
    day = dt.date(2026, 12, 7)
    assert svc.window(day) is not None and svc.window(day).source == "fixed"  # type: ignore[union-attr]
    start, end = day - dt.timedelta(days=10), day + dt.timedelta(days=400)
    svc.calendar.calendar = svc.calendar._build(rows(start, end), start, end, T0.date())
    assert not svc.calendar_degraded and svc.window(day).source == "calendar"  # type: ignore[union-attr]
    assert svc.window(dt.date(2026, 12, 6)) is None  # a Sunday


# ---- the tape stamp ----
def event(i: int) -> list[dict[str, Any]]:
    return [{"T": "q", "S": "AAA", "n": i}]


def test_a_session_written_while_degraded_is_stamped_in_its_manifest_even_when_sealed_by_another_process(
    tmp_path: Path,
) -> None:
    old = dt.datetime(2026, 11, 20, 15, 0, tzinfo=dt.UTC)
    r = TapeRecorder(tmp_path, free_bytes=lambda p: 10**12, calendar_degraded=lambda: True)
    r.record("sip", event(1), old)
    r.flush()
    sealed = TapeRecorder(tmp_path, free_bytes=lambda p: 10**12).seal("2026-11-20")  # the archive job's recorder
    assert sealed is not None and sealed["calendar"] == "degraded"
    assert sealed["window"]["source"] == "fixed"
    on_disk = json.loads((tmp_path / "2026-11-20" / MANIFEST).read_text())
    assert on_disk["calendar"] == "degraded"


def test_a_session_written_with_a_calendar_is_stamped_ok_and_the_mark_is_not_a_part(tmp_path: Path) -> None:
    old = dt.datetime(2026, 11, 20, 15, 0, tzinfo=dt.UTC)
    r = TapeRecorder(tmp_path, free_bytes=lambda p: 10**12)
    r.record("sip", event(1), old)
    r.flush()
    doc = r.seal("2026-11-20")
    assert doc is not None and doc["calendar"] == "ok" and "window" not in doc
    d = TapeRecorder(tmp_path / "d", free_bytes=lambda p: 10**12, calendar_degraded=lambda: True)
    d.record("opra", event(1), old)
    d.flush()
    marked = d.seal("2026-11-20")
    assert marked is not None and [p["file"] for p in marked["parts"]] == ["opra-0001.jsonl.gz"]


# ---- the P2 subscriptions ----
class Wants:
    """Records wants and releases, and stamps each want as the stream client does."""

    def __init__(self) -> None:
        self.by_channel: dict[str, list[str]] = {}
        self.released: dict[str, list[str]] = {}
        self.stamps: dict[str, dict[str, int]] = {}
        self.n = 0

    async def want(self, channel: str, symbols: Any) -> list[str]:
        syms = list(symbols)
        self.by_channel.setdefault(channel, []).extend(syms)
        self.n += 1
        self.stamps.setdefault(channel, {}).update(dict.fromkeys(syms, self.n))
        return []

    def stamp(self, channel: str, symbol: str) -> int | None:
        return self.stamps.get(channel, {}).get(symbol)

    async def release(self, channel: str, stamps: Any) -> list[str]:
        book = self.stamps.get(channel, {})
        gone = [s for s, t in stamps.items() if book.get(s) == t]
        for s in gone:
            del book[s]
        self.released.setdefault(channel, []).extend(gone)
        return gone


def chain_handler(mock_log: list[httpx.Request]) -> Callable[[httpx.Request], httpx.Response]:
    base = data_handler()

    def h(r: httpx.Request) -> httpx.Response:
        mock_log.append(r)
        if r.url.path == "/v1beta1/options/snapshots/AAA":
            occ: dict[str, Any] = {f"AAA261204C{k:08d}": {} for k in (9500, 9900, 10000, 10100, 11000)}
            occ["AAA261211P00010000"] = {}
            occ["AAA2B261204C00100000"] = {}  # an adjusted root is left out
            return httpx.Response(200, json={"snapshots": occ})
        return base(r)

    return h


async def test_p2_subscribes_the_symbols_and_the_nearest_money_contracts_from_the_data_host() -> None:
    seen: list[httpx.Request] = []
    mock = MockData(chain_handler(seen))
    rest = make_rest(mock)
    sip, opra = Wants(), Wants()
    sub = P2Subscriber(("AAA",), 3, rest, sip, opra, now=lambda: T0)  # type: ignore[arg-type]
    await sub.run_once()
    assert sip.by_channel == {"quotes": ["AAA"], "trades": ["AAA"]}
    assert opra.by_channel["quotes"] == ["AAA261204C00010000", "AAA261204C00010100", "AAA261204C00009900"]
    chain = next(r for r in seen if r.url.path == "/v1beta1/options/snapshots/AAA")
    assert chain.url.params["feed"] == "opra" and chain.url.host == "data.alpaca.markets"
    assert {r.url.host for r in seen} == {"data.alpaca.markets"}  # never the trading host


async def test_a_failing_underlying_is_skipped_and_counted(tmp_path: Path) -> None:
    mock = MockData(lambda r: httpx.Response(500) if "options" in r.url.path else data_handler()(r))
    sub = P2Subscriber(("AAA", "BBB"), 3, make_rest(mock), Wants(), Wants(), now=lambda: T0)  # type: ignore[arg-type]
    await sub.run_once()
    assert sub.failed_roots == 2


def test_p2_settings_default_to_ten_underlyings_and_are_validated() -> None:
    s = Settings.from_env({})
    assert s.p2_symbols == DEFAULT_P2_SYMBOLS and len(s.p2_symbols) == 10
    assert Settings.from_env({"QD_MD_P2_SYMBOLS": "spy, qqq"}).p2_symbols == ("SPY", "QQQ")
    for bad in ("SPY,SPY", "SPY,1X", "S P Y"):
        with pytest.raises(ValueError, match="P2_SYMBOLS"):
            Settings.from_env({"QD_MD_P2_SYMBOLS": bad})
    with pytest.raises(ValueError, match="cap"):
        Settings.from_env({"QD_MD_P2_CONTRACTS_PER_ROOT": "400"})


# ---- (3) the healthchecks pings ----
def hc_with(tmp_path: Path, status: int = 200) -> tuple[Any, list[httpx.Request]]:
    seen: list[httpx.Request] = []

    def h(r: httpx.Request) -> httpx.Response:
        seen.append(r)
        return httpx.Response(status)

    d = tmp_path / "sec"
    d.mkdir()
    (d / "qd_hc_ping_key").write_text("K3Y")
    return pings.make(d, None, transport=httpx.MockTransport(h)), seen


def test_a_success_ping_and_a_fail_ping_use_the_slugs_and_the_key_from_the_secret_file(tmp_path: Path) -> None:
    hc, seen = hc_with(tmp_path)
    assert pings.report(hc, pings.PROBE, 0) and pings.report(hc, pings.ARCHIVE, 2) and pings.report(hc, pings.LIVE, 1)
    assert [r.url.path for r in seen] == [
        "/K3Y/qd-market-data-probe",
        "/K3Y/qd-market-data-archive/fail",
        "/K3Y/qd-market-data-live/fail",
    ]
    assert seen[1].content.decode().endswith("exit 2") and "AAPL" not in seen[1].content.decode()


def test_a_missing_key_or_a_dead_healthchecks_never_changes_a_result(tmp_path: Path) -> None:
    assert pings.make(tmp_path / "none", None) is None
    assert pings.report(None, pings.LIVE, 0) is False
    hc, _ = hc_with(tmp_path, status=500)
    assert pings.report(hc, pings.LIVE, 0) is False


@pytest.mark.parametrize(("cmd", "slug"), [("probe", pings.PROBE), ("archive", pings.ARCHIVE), ("live", pings.LIVE)])
def test_every_job_pings_its_slug_with_its_exit_code_a_refusal_included(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, cmd: str, slug: str
) -> None:
    hc, seen = hc_with(tmp_path)
    monkeypatch.setattr(pings, "make", lambda *a, **k: hc)
    monkeypatch.setattr(entry, "SECRETS_DIR", tmp_path / "none")
    monkeypatch.setenv("QD_MD_DATA_DIR", str(tmp_path / "data"))
    monkeypatch.setattr(entry, "_live", lambda s: 0)
    assert entry.main([cmd]) in (0, 1, 2)  # probe and archive refuse here: no secrets in the test
    assert [r.url.path for r in seen][-1].startswith(f"/K3Y/{slug}")
    if cmd != "live":  # a refusal (no data key, no R2 secrets) is exit 2: a fail ping
        assert seen[-1].url.path.endswith("/fail")


def test_the_with_ping_helper_turns_a_refusal_into_exit_2_and_a_fail_ping(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    hc, seen = hc_with(tmp_path)

    def refuse() -> int:
        raise FailClosedError("X", "no")

    monkeypatch.setattr(pings, "make", lambda *a, **k: hc)
    assert entry._with_ping(refuse, pings.PROBE, Settings(data_dir=tmp_path), tmp_path) == 2
    assert seen[0].url.path == "/K3Y/qd-market-data-probe/fail"


def test_the_liveness_check_passes_on_200_degraded_and_fails_on_503_or_silence(monkeypatch: pytest.MonkeyPatch) -> None:
    s = Settings()
    monkeypatch.setattr(httpx, "get", lambda *a, **k: httpx.Response(200, json={"status": "degraded"}))
    assert entry._live(s) == 0
    monkeypatch.setattr(httpx, "get", lambda *a, **k: httpx.Response(503))
    assert entry._live(s) == 1

    def dead(*a: Any, **k: Any) -> Any:
        raise httpx.ConnectError("x")

    monkeypatch.setattr(httpx, "get", dead)
    assert entry._live(s) == 1


# ---- the ledger and (4) p2-report ----
async def test_the_service_counts_heartbeats_probes_and_429s_in_the_ledger(tmp_path: Path) -> None:
    svc, _, _ = make_service(tmp_path, calendar=False)
    svc.ledger = Ledger(tmp_path / "p2", now=lambda: T0)
    await svc._probe_gate()
    svc.heartbeat_doc()
    svc._on_heartbeat(True, "http_200")
    svc._on_heartbeat(False, "network_ConnectError")
    day = (tmp_path / "p2").glob("*.jsonl")
    lines = [json.loads(x) for f in day for x in f.read_text().splitlines()]
    assert [x["k"] for x in lines] == ["ent", "hb", "hb"]
    assert lines[1]["cal"] == "degraded" and lines[1]["iw"] == 1 and lines[1]["c"]["calendar"] == "down"


def test_p2_report_prints_numbers_and_codes_only(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    day = dt.date(2026, 12, 7)
    led = Ledger(tmp_path / "p2", now=lambda: dt.datetime(2026, 12, 7, 15, 0, tzinfo=dt.UTC))
    for i in range(10):
        led.add(
            "hb",
            ok=i != 9,
            code="http_200" if i != 9 else "network_X",
            cal="degraded",
            iw=1,
            wm=960,
            st="degraded",
            c={"stream_sip": "ok", "stream_opra": "ok" if i < 5 else "down"},
        )
    led.add("429")
    led.add("ent", sip=200, opra=200)
    (tmp_path / "entitlement").mkdir()
    (tmp_path / "entitlement" / "2026-12-07.json").write_text(
        json.dumps({"sip": {"status": 200, "code": None}, "opra": {"status": 200, "code": None}})
    )
    r = TapeRecorder(tmp_path / "tape", free_bytes=lambda p: 10**12, calendar_degraded=lambda: True)
    r.record("sip", [{"T": "q", "S": "SECRETSYM", "bp": 123.45}], dt.datetime(2026, 12, 7, 15, 0, tzinfo=dt.UTC))
    r.flush()
    r.seal("2026-12-07")
    text = "\n".join(report(tmp_path, day))
    assert "rest_429 count=1" in text and "heartbeat delivered=9 failed=1 failure_codes=network_X" in text
    assert "feed=sip window_minutes=960 ticks_in_window=10 ticks_up=10 uptime_pct=1.0" in text
    assert "feed=opra window_minutes=960 ticks_in_window=10 ticks_up=5 uptime_pct=0.5" in text
    assert "calendar=degraded rows=1" in text and "feed=sip parts=1" in text
    assert "entitlement job feed=sip status=200" in text and "probes=1 not_200=0" in text
    assert "SECRETSYM" not in text and "123.45" not in text
    assert "loop_lag ticks=0" in text and "tape_writer" not in text  # a ledger from before the lag field


def test_p2_report_prints_the_loop_lag_and_the_tape_backpressure_from_the_heartbeat_rows(tmp_path: Path) -> None:
    day = dt.date(2026, 12, 8)
    led = Ledger(tmp_path / "p2", now=lambda: dt.datetime(2026, 12, 8, 15, 0, tzinfo=dt.UTC))
    led.add("hb", ok=True, code="http_200", cal="ok", iw=1, wm=960, st="ok", c={})  # an older row shape
    for i, (mx, tick) in enumerate([(120, 120), (3400, 3400), (3400, 40)]):
        led.add(
            "hb",
            ok=True,
            code="http_200",
            cal="ok",
            iw=1,
            wm=960,
            st="ok",
            c={},
            lag={"max_ms": mx, "p99_ms": 30 + i, "over": 1 if mx > 500 else 0, "tick_max_ms": tick},
            tape={"pending": 5000 * i, "inline": 1 if i == 2 else 0},
        )
    text = "\n".join(report(tmp_path, day))
    assert "loop_lag ticks=3 max_ms=3400 p99_ms=32 over_500ms=1 tick_max_ms_over_500=1" in text
    assert "tape_writer inline_flushes=1 pending_rows_max=10000 writer_errors=0" in text
    assert "heartbeat delivered=4 failed=0" in text


def test_p2_report_loop_lag_counts_per_tick_and_starts_again_after_a_restart(tmp_path: Path) -> None:
    """The monitor's max and over-count run from process start: the report must not carry an earlier process's totals
    into the day (F13). max_ms is the worst tick_max_ms; over_500ms sums each tick's rise in the running count, and a
    fall in the count or in the samples is a restart, whose first row counts whole. The first row is the baseline."""
    day = dt.date(2026, 12, 9)
    led = Ledger(tmp_path / "p2", now=lambda: dt.datetime(2026, 12, 9, 15, 0, tzinfo=dt.UTC))
    rows = [  # (over, n, max_ms, tick_max_ms): an old process with large totals, then a restart
        (5031, 1000, 8273, 10),
        (5031, 1060, 8273, 20),
        (2, 60, 700, 700),  # restarted: 2 stalls since its start count whole
        (5, 120, 900, 900),
        (6, 180, 900, 600),
    ]
    for over, n, mx, tick in rows:
        led.add(
            "hb",
            ok=True,
            code="http_200",
            cal="ok",
            iw=1,
            wm=960,
            st="ok",
            c={},
            lag={"max_ms": mx, "p99_ms": 400, "over": over, "n": n, "tick_max_ms": tick},
        )
    text = "\n".join(report(tmp_path, day))
    assert "loop_lag ticks=5 max_ms=900 p99_ms=400 over_500ms=6 tick_max_ms_over_500=3" in text


@pytest.mark.parametrize(
    ("rows", "over"),
    [
        ([(3, 1000), (3, 60), (4, 120)], 4),  # restart seen only by n falling: the new row's 3 count whole, then +1
        ([(2, 60), (3, 120)], 3),  # the day's first row is a process a tick old: its 2 count
        ([(2, 5000), (3, 5060)], 1),  # the day's first row is an old process: baseline
        ([(7, 5000)], 0),
    ],
)
def test_p2_report_over_500ms_restart_by_samples_and_a_fresh_first_row(
    tmp_path: Path, rows: list[tuple[int, int]], over: int
) -> None:
    day = dt.date(2026, 12, 9)
    led = Ledger(tmp_path / "p2", now=lambda: dt.datetime(2026, 12, 9, 15, 0, tzinfo=dt.UTC))
    for o, n in rows:
        led.add(
            "hb",
            ok=True,
            code="http_200",
            cal="ok",
            iw=1,
            wm=960,
            st="ok",
            c={},
            lag={"max_ms": 0, "p99_ms": 0, "over": o, "n": n, "tick_max_ms": 0},
        )
    text = "\n".join(report(tmp_path, day))
    assert f" over_500ms={over} " in text


def test_p2_report_command_needs_a_day_and_prints(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("QD_MD_DATA_DIR", str(tmp_path))
    assert entry.main(["p2-report", "--day", "2026-12-07"]) == 0
    assert "p2-report day=2026-12-07" in capsys.readouterr().out
    with pytest.raises(SystemExit):
        entry.main(["p2-report"])


class Runs:
    """A P2 subscriber that only counts its runs."""

    def __init__(self) -> None:
        self.runs = 0
        self.failed_roots = 0

    async def run_once(self) -> None:
        self.runs += 1


async def one_p2_pass(svc: Service, monkeypatch: pytest.MonkeyPatch) -> list[float]:
    """Run the P2 loop until its first sleep and return the waits it asked for."""
    waits: list[float] = []

    async def stop(s: float) -> None:
        waits.append(s)
        raise asyncio.CancelledError

    monkeypatch.setattr("quantdesk_market_data.service.asyncio.sleep", stop)
    with pytest.raises(asyncio.CancelledError):
        await svc._p2_loop()
    return waits


@pytest.mark.parametrize("calendar", [False, True])
async def test_the_p2_subscriptions_run_with_or_without_a_real_calendar(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, calendar: bool
) -> None:
    # 2026-12-14: the first session with execution's calendar relay recorded no P2 roots, because a real calendar
    # switched the P2 subscriptions off and no engine was asking for data. P2 needs them until it is closed.
    svc, _, _ = make_service(tmp_path, calendar=calendar)
    assert await svc.gate.probe()
    assert svc.calendar_degraded is not calendar
    sub = Runs()
    svc.p2 = sub  # type: ignore[assignment]
    assert await one_p2_pass(svc, monkeypatch) == [3600.0] and sub.runs == 1


async def test_the_p2_subscriptions_wait_for_the_entitlement(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    svc, _, _ = make_service(tmp_path, calendar=True)  # gate never probed
    sub = Runs()
    svc.p2 = sub  # type: ignore[assignment]
    assert await one_p2_pass(svc, monkeypatch) == [60.0] and sub.runs == 0


def moving_chain(strikes: list[list[int]], spot: list[float]) -> Callable[[httpx.Request], httpx.Response]:
    """A data host whose AAA spot and near-the-money strikes change on each P2 pass."""
    base = data_handler()
    calls = {"quote": 0, "chain": 0}

    def h(r: httpx.Request) -> httpx.Response:
        if r.url.path == "/v1beta1/options/snapshots/AAA":
            i = min(calls["chain"], len(strikes) - 1)
            calls["chain"] += 1
            return httpx.Response(200, json={"snapshots": {f"AAA261204C{k:08d}": {} for k in strikes[i]}})
        if r.url.path.endswith("/AAA/quotes/latest"):
            i = min(calls["quote"], len(spot) - 1)
            calls["quote"] += 1
            p = spot[i]
            return httpx.Response(200, json={"symbol": "AAA", "quote": {"t": "2026-12-04T15:00:00Z", "bp": p, "ap": p}})
        return base(r)

    return h


async def test_a_refresh_releases_the_contracts_it_no_longer_picks_but_keeps_one_an_engine_wanted() -> None:
    mock = MockData(moving_chain([[9900, 10000, 10100], [10100, 10200, 10300]], [100.0, 102.0]))
    opra = Wants()
    sub = P2Subscriber(("AAA",), 3, make_rest(mock), Wants(), opra, now=lambda: T0)  # type: ignore[arg-type]
    await sub.run_once()
    first = list(opra.stamps["quotes"])
    assert len(first) == 3
    await opra.want("quotes", ["AAA261204C00009900"])  # an engine reads this one meanwhile
    await sub.run_once()
    assert opra.released["quotes"] == ["AAA261204C00010000"]  # 9900 is the engine's now; 10100 is picked again
    assert sorted(opra.released["trades"]) == ["AAA261204C00009900", "AAA261204C00010000"]
    assert sorted(opra.stamps["trades"]) == ["AAA261204C00010100", "AAA261204C00010200", "AAA261204C00010300"]


async def test_a_failed_refresh_keeps_the_previous_contracts() -> None:
    ok = moving_chain([[9900, 10000, 10100]], [100.0])
    fail = {"on": False}

    def h(r: httpx.Request) -> httpx.Response:
        return httpx.Response(500) if fail["on"] and "options" in r.url.path else ok(r)

    opra = Wants()
    sub = P2Subscriber(("AAA",), 3, make_rest(MockData(h)), Wants(), opra, now=lambda: T0)  # type: ignore[arg-type]
    await sub.run_once()
    fail["on"] = True
    await sub.run_once()
    assert sub.failed_roots == 1 and opra.released == {} and len(opra.stamps["quotes"]) == 3


async def test_the_p2_view_counts_what_each_root_holds_now() -> None:
    ok = moving_chain([[9900, 10000, 10100], [10100, 10200, 10300, 10400]], [100.0, 102.0])
    fail = {"on": False}

    def h(r: httpx.Request) -> httpx.Response:
        return httpx.Response(500) if fail["on"] and "options" in r.url.path else ok(r)

    sub = P2Subscriber(("AAA",), 3, make_rest(MockData(h)), Wants(), Wants(), now=lambda: T0)  # type: ignore[arg-type]
    assert sub.view() == {
        "roots": 1,
        "contracts_held": 0,
        "per_root": {"AAA": 0},
        "failed_roots": 0,
        "last_run_at": None,
    }
    await sub.run_once()
    await sub.run_once()  # the price moved: three new contracts, the old ones released, still three held
    v = sub.view()
    assert v == {
        "roots": 1,
        "contracts_held": 3,
        "per_root": {"AAA": 3},
        "failed_roots": 0,
        "last_run_at": T0.astimezone(dt.UTC).isoformat(),
    }
    fail["on"] = True
    await sub.run_once()
    assert sub.view()["per_root"] == {"AAA": 3} and sub.view()["failed_roots"] == 1


async def test_streams_answers_with_counts_whatever_the_gate_says(tmp_path: Path) -> None:
    svc, _, _ = make_service(tmp_path, data_handler(sip_status=403))
    await svc.gate.probe()
    c = httpx.AsyncClient(transport=httpx.ASGITransport(app=make_app(svc)), base_url="http://md")
    r = await c.get("/streams")
    assert r.status_code == 200 and r.headers["cache-control"] == "no-store"
    assert r.json() == {"sip": None, "opra": None, "p2": None, "served_at": T0.astimezone(dt.UTC).isoformat()}
    svc.p2 = P2Subscriber(("AAA", "BBB"), 3, make_rest(MockData(data_handler())), Wants(), Wants(), now=lambda: T0)  # type: ignore[arg-type]
    assert (await c.get("/streams")).json()["p2"]["per_root"] == {"AAA": 0, "BBB": 0}


async def test_the_p2_view_counts_only_contracts_still_on_the_stream() -> None:
    opra = Wants()
    sub = P2Subscriber(("AAA",), 3, make_rest(MockData(moving_chain([[9900, 10000, 10100]], [100.0]))), Wants(), opra)  # type: ignore[arg-type]
    await sub.run_once()
    assert sub.view()["per_root"] == {"AAA": 3}
    del opra.stamps["quotes"]["AAA261204C00010000"]  # an engine's wants pushed it out over the quote cap
    assert sub.view()["per_root"] == {"AAA": 2} and sub.view()["contracts_held"] == 2


async def test_a_pass_that_stops_part_way_counts_every_root_as_failed() -> None:
    class Breaks(Wants):
        broken = False

        async def want(self, channel: str, symbols: Any) -> list[str]:
            if self.broken:
                raise RuntimeError("socket closed")
            return await super().want(channel, symbols)

    clock = {"t": T0}
    opra = Breaks()
    rest = make_rest(MockData(moving_chain([[9900, 10000, 10100]], [100.0])))
    sub = P2Subscriber(("AAA", "BBB"), 3, rest, Wants(), opra, now=lambda: clock["t"])  # type: ignore[arg-type]
    await sub.run_once()
    first = sub.view()["last_run_at"]
    clock["t"] = T0 + dt.timedelta(hours=1)
    opra.broken = True
    with pytest.raises(RuntimeError):
        await sub.run_once()
    v = sub.view()
    assert v["failed_roots"] == 2 and v["last_run_at"] == first


async def test_a_pass_that_stops_at_the_stock_stream_counts_every_root_as_failed() -> None:
    class Breaks(Wants):
        async def want(self, channel: str, symbols: Any) -> list[str]:
            raise RuntimeError("socket closed")

    rest = make_rest(MockData(moving_chain([[9900, 10000, 10100]], [100.0])))
    sub = P2Subscriber(("AAA", "BBB"), 3, rest, Breaks(), Wants(), now=lambda: T0)  # type: ignore[arg-type]
    with pytest.raises(RuntimeError):
        await sub.run_once()
    assert sub.view()["failed_roots"] == 2 and sub.view()["last_run_at"] is None


# ---- p2-report tape counts come from the sealed manifest (defect 5): exact, or `unknown` with a reason, never a guess


def sealed_day(tmp_path: Path, session: str = "2026-12-07", seal: bool = True) -> Path:
    """A tape folder with two SIP rows and three OPRA rows, sealed unless `seal` is false."""
    r = TapeRecorder(tmp_path / "tape", free_bytes=lambda p: 10**12, calendar_degraded=lambda: True)
    at = dt.datetime(2026, 12, 7, 15, 0, tzinfo=dt.UTC)
    r.record("sip", [{"T": "q", "i": i} for i in range(2)], at)
    r.record("opra", [{"T": "q", "i": i} for i in range(3)], at)
    r.flush()
    if seal:
        r.seal(session)
    return tmp_path / "tape" / session


def tape_lines(tmp_path: Path) -> list[str]:
    return [x for x in report(tmp_path, dt.date(2026, 12, 7)) if x.startswith("tape session=2026-12-07")]


def rewrite_manifest(folder: Path, change: Callable[[dict[str, Any]], Any]) -> None:
    doc = json.loads((folder / MANIFEST).read_text())
    (folder / MANIFEST).write_text(json.dumps(change(doc)))


def assert_uncounted(lines: list[str], reason: str) -> None:
    feeds = [x for x in lines if " feed=" in x]
    assert len(feeds) == 2
    assert all(x.endswith(f"rows=unknown reason={reason}") for x in feeds), feeds
    assert set(feeds) <= set(unknown_rows(lines))


def test_p2_report_takes_each_feeds_rows_from_the_sealed_manifest(tmp_path: Path) -> None:
    folder = sealed_day(tmp_path)
    doc = json.loads((folder / MANIFEST).read_text())
    size = {f: sum(p["bytes"] for p in doc["parts"] if p["file"].startswith(f)) for f in ("sip", "opra")}
    lines = tape_lines(tmp_path)
    assert f"tape session=2026-12-07 feed=sip parts=1 bytes={size['sip']} rows=2" in lines
    assert f"tape session=2026-12-07 feed=opra parts=1 bytes={size['opra']} rows=3" in lines
    assert "tape session=2026-12-07 calendar=degraded rows=5" in lines and unknown_rows(lines) == []


def test_p2_report_counts_no_rows_of_a_session_not_yet_sealed(tmp_path: Path) -> None:
    sealed_day(tmp_path, seal=False)
    lines = tape_lines(tmp_path)
    assert lines[0] == "tape session=2026-12-07 present=yes sealed=no"
    assert_uncounted(lines, "NOT_SEALED")
    assert any(x.startswith("tape session=2026-12-07 feed=sip parts=1 bytes=") for x in lines)  # what is on disk


def test_p2_report_counts_nothing_from_a_manifest_that_does_not_parse_or_is_not_an_object(tmp_path: Path) -> None:
    folder = sealed_day(tmp_path)
    for body in ("{not json", "[1, 2]"):
        (folder / MANIFEST).write_text(body)
        lines = tape_lines(tmp_path)
        assert "tape session=2026-12-07 present=yes sealed=yes" in lines
        assert "tape session=2026-12-07 calendar=unknown rows=unknown" in lines
        assert_uncounted(lines, "MANIFEST_UNREADABLE")


def test_p2_report_prints_no_total_and_no_counts_when_the_manifest_has_no_total(tmp_path: Path) -> None:
    folder = sealed_day(tmp_path)
    rewrite_manifest(folder, lambda d: {k: v for k, v in d.items() if k != "rows"})
    lines = tape_lines(tmp_path)
    assert "tape session=2026-12-07 calendar=degraded rows=unknown" in lines  # was `rows=0`: a guess
    assert_uncounted(lines, "MANIFEST_INCOMPLETE")


@pytest.mark.parametrize("bad", [None, "2", -1, True, 2.0])
def test_p2_report_counts_nothing_when_a_part_has_no_whole_row_count(tmp_path: Path, bad: Any) -> None:
    folder = sealed_day(tmp_path)

    def change(d: dict[str, Any]) -> dict[str, Any]:
        if bad is None:
            del d["parts"][0]["rows"]
        else:
            d["parts"][0]["rows"] = bad
        return d

    rewrite_manifest(folder, change)
    assert_uncounted(tape_lines(tmp_path), "MANIFEST_PART_INCOMPLETE")


def test_p2_report_counts_nothing_when_the_parts_do_not_add_up_to_the_total(tmp_path: Path) -> None:
    folder = sealed_day(tmp_path)
    rewrite_manifest(folder, lambda d: {**d, "rows": d["rows"] + 1})
    assert_uncounted(tape_lines(tmp_path), "MANIFEST_SUM_DIFFERS")


def test_p2_report_counts_nothing_when_a_listed_part_is_gone_as_after_a_partial_prune(tmp_path: Path) -> None:
    folder = sealed_day(tmp_path)
    next(folder.glob("opra-*.jsonl.gz")).unlink()
    assert_uncounted(tape_lines(tmp_path), "MANIFEST_FILES_DIFFER")


def test_p2_report_counts_nothing_when_a_part_is_not_in_the_manifest(tmp_path: Path) -> None:
    folder = sealed_day(tmp_path)
    (folder / "sip-9999.jsonl.gz").write_bytes(next(folder.glob("sip-*.jsonl.gz")).read_bytes())
    assert_uncounted(tape_lines(tmp_path), "MANIFEST_FILES_DIFFER")


def test_p2_report_counts_nothing_when_a_part_is_not_the_size_the_manifest_says(tmp_path: Path) -> None:
    folder = sealed_day(tmp_path)
    part = next(folder.glob("sip-*.jsonl.gz"))
    part.write_bytes(part.read_bytes() + b"\0")
    assert_uncounted(tape_lines(tmp_path), "MANIFEST_FILES_DIFFER")


def test_p2_report_counts_nothing_when_the_manifest_lists_a_feed_it_does_not_know(tmp_path: Path) -> None:
    folder = sealed_day(tmp_path)

    def change(d: dict[str, Any]) -> dict[str, Any]:
        d["parts"][0]["file"] = "bars-0001.jsonl.gz"
        return d

    rewrite_manifest(folder, change)
    assert_uncounted(tape_lines(tmp_path), "MANIFEST_FEED_UNKNOWN")


def test_p2_report_command_exits_3_and_says_so_when_a_count_is_unknown(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("QD_MD_DATA_DIR", str(tmp_path))
    sealed_day(tmp_path, seal=False)
    assert entry.main(["p2-report", "--day", "2026-12-07"]) == 3
    got = capsys.readouterr()
    assert "rows=unknown reason=NOT_SEALED" in got.out
    assert "tape rows not counted on 2 line(s); exit 3" in got.err
    sealed_day(tmp_path / "other")
    monkeypatch.setenv("QD_MD_DATA_DIR", str(tmp_path / "other"))
    assert entry.main(["p2-report", "--day", "2026-12-07"]) == 0
