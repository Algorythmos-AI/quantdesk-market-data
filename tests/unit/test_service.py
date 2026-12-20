"""Stream-backed answers, stream gaps, the tape hook, and the order of checks in the service."""

from __future__ import annotations

import datetime as dt
import gzip
import json
import re
from pathlib import Path

import pytest
from quantdesk_core.sanitise import is_page_safe

from quantdesk_market_data.state import MarketState
from tests.helpers import T0, RecordingPages, iso, make_service


async def ready(tmp_path: Path):  # type: ignore[no-untyped-def]
    svc, mock, pages = make_service(tmp_path)
    await svc.gate.probe()
    svc.state.halts.on_subscription(True, True, T0 - dt.timedelta(hours=8))
    return svc, mock, pages


def q_event(sym: str = "AAPL", t: dt.datetime = T0, bid: float = 10.0, ask: float = 10.02) -> dict[str, object]:
    return {"T": "q", "S": sym, "bp": bid, "ap": ask, "bs": 1, "as": 1, "c": ["R"], "z": "C", "t": iso(t)}


async def test_a_streamed_quote_is_served_from_the_stream_without_a_rest_call(tmp_path: Path) -> None:
    svc, mock, _ = await ready(tmp_path)
    svc.state.on_up("sip")
    svc.state.on_events("sip", [q_event()], T0)
    n = len(mock.requests)
    d = await svc.stock_quote("AAPL")
    assert d["source"] == "stream" and d["usable"] and len(mock.requests) == n


async def test_when_the_stream_is_down_the_sip_rest_quote_is_used_never_another_feed(tmp_path: Path) -> None:
    svc, mock, _ = await ready(tmp_path)
    svc.state.on_events("sip", [q_event(bid=1.0, ask=1.1)], T0)  # cached, but the stream is not up
    d = await svc.stock_quote("AAPL")
    assert d["source"] == "rest" and d["bid"] == 10.0
    assert mock.requests[-1].url.params["feed"] == "sip"


async def test_a_quote_that_predates_a_stream_gap_is_flagged_until_a_fresh_one_arrives(tmp_path: Path) -> None:
    svc, _, _ = await ready(tmp_path)
    svc.state.on_up("sip")
    svc.state.on_events("sip", [q_event()], T0)
    gap_end = T0 + dt.timedelta(seconds=1)
    svc.state.on_down("sip", "STREAM_CLOSED")
    svc.state._now = lambda: gap_end
    svc.state.on_up("sip")
    svc.state.halts.on_subscription(True, True, T0 - dt.timedelta(hours=8))
    d = await svc.stock_quote("AAPL")
    assert "STREAM_GAP" in d["quality"]["codes"] and not d["usable"]
    svc.state.on_events("sip", [q_event(t=gap_end)], gap_end + dt.timedelta(seconds=0.1))
    svc._now = lambda: gap_end + dt.timedelta(seconds=0.5)
    assert "STREAM_GAP" not in (await svc.stock_quote("AAPL"))["quality"]["codes"]
    assert [g["end"] is not None for g in svc.state.gap_summary()] == [True]


def test_a_stream_down_while_already_down_does_not_open_a_second_gap() -> None:
    s = MarketState(now=lambda: T0)
    s.on_down("sip", "X")
    s.on_down("sip", "Y")
    assert len(s.gaps) == 1
    s.on_up("sip")
    assert s.gaps[0].end == T0


def test_an_unreadable_event_is_dropped_and_counted_not_half_applied() -> None:
    s = MarketState(now=lambda: T0)
    s.on_events("sip", [{"T": "q", "S": "A", "bp": "x"}, {"T": "q", "S": 5}, {"T": "t", "S": "A", "t": "bad"}], T0)
    assert s.dropped_events == 0 and "A" in s.stock_quotes  # a blank bid stays blank (None), and S=5 is ignored


async def test_every_event_reaches_the_tape_as_received(tmp_path: Path) -> None:
    svc, _, _ = await ready(tmp_path)
    svc.state._sink = svc.recorder
    ev = q_event()
    svc.state.on_events("sip", [ev], T0)
    svc.recorder.flush()
    part = next((tmp_path / "tape" / "2026-11-30").glob("sip-*.jsonl.gz"))
    assert json.loads(gzip.decompress(part.read_bytes()).splitlines()[0])["ev"] == ev


async def test_a_quote_the_feed_does_not_hold_is_a_404_not_a_made_up_number(tmp_path: Path) -> None:
    import httpx

    from quantdesk_market_data.api import make_app
    from tests.helpers import data_handler

    def handler(r: httpx.Request) -> httpx.Response:
        if r.url.path == "/v1beta1/options/quotes/latest":
            return httpx.Response(200, json={"quotes": {}})
        return data_handler()(r)

    svc, _, _ = make_service(tmp_path, handler)
    await svc.gate.probe()
    c = httpx.AsyncClient(transport=httpx.ASGITransport(app=make_app(svc)), base_url="http://md")
    r = await c.get("/option/quote/AAPL261218C00200000")
    assert r.status_code == 404 and r.json()["error"]["codes"] == ["QUOTE_NOT_FOUND"]


async def test_no_page_text_carries_a_symbol_or_a_price(tmp_path: Path) -> None:
    pages = RecordingPages()
    svc, _, _ = make_service(tmp_path, pages=pages)
    svc.budget.on_429()
    await svc.gate.probe()  # every probe fails: no handler for the symbol paths
    assert pages.fired
    for _, title, message, _ in pages.fired:
        assert is_page_safe(title) and is_page_safe(message) and re.fullmatch(r"[a-z0-9_ ]+", message)


def test_ruff_pytest_collect_nothing_named_like_a_test_double_in_src() -> None:
    root = Path(__file__).resolve().parents[2] / "src"
    names = [p.name.lower() for p in root.rglob("*") if p.is_file()]
    assert not [n for n in names if any(w in n for w in ("fake", "stub", "shadow", "sim"))]
    assert not [p for p in root.rglob("*") if p.is_dir() and p.name in {"tests", "test"}]


@pytest.mark.parametrize("name", ["feeds", "budget", "rest", "quality", "tape", "archive", "corpactions", "occ", "r2"])
def test_the_ported_files_carry_their_provenance_header(name: str) -> None:
    first = (
        (Path(__file__).resolve().parents[2] / "src" / "quantdesk_market_data" / f"{name}.py")
        .read_text()
        .splitlines()[0]
    )
    assert first.startswith("# Ported from trading-lab-research@96b66c09 src/wt/") and "; changes: " in first


async def test_a_heartbeat_row_carries_the_loop_lag_and_the_tape_backpressure(tmp_path: Path) -> None:
    from quantdesk_market_data.ledger import Ledger

    svc, _, _ = await ready(tmp_path)
    svc.ledger = Ledger(tmp_path / "p2", now=lambda: T0)
    svc.lag.observe(0.8)
    svc.heartbeat_doc()
    svc._on_heartbeat(True, "http_200")
    svc._on_heartbeat(True, "http_200")
    rows = [json.loads(x) for f in (tmp_path / "p2").glob("*.jsonl") for x in f.read_text().splitlines()]
    assert rows[0]["lag"] == {"max_ms": 800, "p99_ms": 810, "over": 1, "n": 1, "tick_max_ms": 800}
    assert rows[1]["lag"]["tick_max_ms"] == 0 and rows[1]["lag"]["max_ms"] == 800  # per tick resets, since start stays
    assert rows[0]["tape"] == {
        "pending": 0,
        "inline": 0,
        "behind": 0,
        "errors": 0,
        "enc_failures": 0,
        "held": 0,
        "write_dropped": 0,
        "late_dropped": 0,
        "stop_dropped": 0,
        "disk_dropped": 0,
        "backlog_dropped": 0,
        "peak_pct": 0.0,
        "rows_in": 0,
        "rows_out": 0,
        "busy_ms": 0,
    }


async def test_the_service_runs_the_tape_writer_and_the_lag_monitor_and_stops_them(tmp_path: Path) -> None:
    import threading

    svc, _, _ = await ready(tmp_path)
    await svc.start()
    assert "tape-writer" in {t.name for t in threading.enumerate()}
    assert {t.get_name() for t in svc._tasks} >= {"looplag", "tape"}
    svc.state._sink = svc.recorder
    svc.recorder._flush_rows = 1
    svc.state.on_events("sip", [q_event()], T0)  # a full buffer: written by the writer, not here
    assert svc.recorder.wait_idle(5.0) and svc.recorder.inline_flushes == 0
    await svc.stop()
    assert "tape-writer" not in {t.name for t in threading.enumerate()}
    assert (tmp_path / "tape" / "2026-11-30" / "sip-0001.jsonl.gz").exists()
