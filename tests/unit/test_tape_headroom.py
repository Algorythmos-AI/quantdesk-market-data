"""The tape's headroom is visible before a row is lost: a page at half the bound, a `/health` check, a header, the
heartbeat's peak and rates, and a p2-report line. On 12-09 to 12-18 the only signal was the drop itself."""

from __future__ import annotations

import datetime as dt
from pathlib import Path

import httpx
from quantdesk_core.contracts import errors as contract_errors

from quantdesk_market_data.api import make_app
from quantdesk_market_data.ledger import Ledger
from quantdesk_market_data.p2_report import report
from quantdesk_market_data.tape import HEADROOM_CLEAR, HEADROOM_PAGE, ROW_BYTES, TapeRecorder
from tests.helpers import RecordingPages, make_service

T = dt.datetime(2026, 11, 30, 15, 0, tzinfo=dt.UTC)
BOUND = 100 * ROW_BYTES  # a buffer of 100 decoded rows


def recorder(tmp_path: Path, pages: RecordingPages) -> TapeRecorder:
    # no writer: the caller flushes; a part is 1000 rows, so nothing is written before the explicit flush
    return TapeRecorder(tmp_path, pages=pages, flush_rows=1000, max_buffer_bytes=BOUND, free_bytes=lambda p: 10**12)


def low(r: TapeRecorder) -> bool:  # read afresh each time (mypy would keep an asserted property's value)
    return r.headroom_low


def rows(r: TapeRecorder, n: int) -> None:
    r.record("opra", [{"T": "q", "n": i} for i in range(n)], T)


def test_the_buffer_reaching_half_its_bound_pages_before_any_row_is_dropped(tmp_path: Path) -> None:
    pages = RecordingPages()
    r = recorder(tmp_path, pages)
    rows(r, int(100 * HEADROOM_PAGE) + 5)  # 55% of the bound: nothing dropped yet
    assert r.backlog_dropped == 0 and pages.fired == []
    r.flush()
    assert pages.fired_keys() == ["md-tape-headroom"] and pages.fired[0][2] == "tape_headroom_low"
    assert r.headroom_low and r.backlog_dropped == 0 and r.rows_recorded == 55
    rows(r, int(100 * HEADROOM_PAGE) + 5)
    r.flush()
    assert len(pages.fired) == 1  # paged once while it lasts


def test_the_headroom_page_resolves_once_the_buffer_is_back_under_a_tenth(tmp_path: Path) -> None:
    pages = RecordingPages()
    r = recorder(tmp_path, pages)
    rows(r, 60)
    r.flush()
    rows(r, int(100 * HEADROOM_CLEAR) + 5)  # 15%: not yet clear
    r.flush()
    assert low(r) and pages.resolved == []
    rows(r, 2)
    r.flush()
    assert not low(r) and [x[0] for x in pages.resolved] == ["md-tape-headroom"]
    rows(r, 60)
    r.flush()
    assert len(pages.fired) == 2  # a second burst the same day pages again


def test_a_buffer_under_half_its_bound_never_pages(tmp_path: Path) -> None:
    pages = RecordingPages()
    r = recorder(tmp_path, pages)
    rows(r, int(100 * HEADROOM_PAGE) - 5)
    r.flush()
    assert pages.fired == [] and not r.headroom_low


def test_the_heartbeat_peak_is_the_highest_charge_since_the_last_heartbeat(tmp_path: Path) -> None:
    r = recorder(tmp_path, RecordingPages())
    rows(r, 30)
    r.flush()  # the buffer is empty again, but the peak is kept for the heartbeat
    assert r.buffer_bytes() == 0 and r.take_peak() == 30 * ROW_BYTES
    assert r.take_peak() == 0  # starts again from the charge now
    assert r.rows_in == 30


async def test_health_says_tape_headroom_low_and_the_header_carries_the_buffer(tmp_path: Path) -> None:
    pages = RecordingPages()
    svc, _, _ = make_service(tmp_path, pages=pages)
    assert await svc.gate.probe()
    c = httpx.AsyncClient(transport=httpx.ASGITransport(app=make_app(svc)), base_url="http://md")
    resp = await c.get("/health")
    check = next(x for x in resp.json()["checks"] if x["name"] == "tape_headroom")
    assert (check["status"], check["code"]) == ("ok", None)
    assert resp.headers["x-qd-tape-buffer-pct"] == "0.0"
    svc.recorder._headroom_day = dt.date(2026, 11, 30)  # paged and not yet cleared
    resp = await c.get("/health")
    check = next(x for x in resp.json()["checks"] if x["name"] == "tape_headroom")
    assert (check["status"], check["code"]) == ("degraded", "TAPE_HEADROOM_LOW")
    assert contract_errors("health", resp.json()) == []  # the numbers ride as a header: the body stays the contract


def test_p2_report_prints_the_tape_headroom_from_the_heartbeat_rows(tmp_path: Path) -> None:
    day = dt.date(2026, 12, 8)
    at = [dt.datetime(2026, 12, 8, 14, 30, tzinfo=dt.UTC)]
    led = Ledger(tmp_path / "p2", now=lambda: at[0])
    led.add("hb", ok=True, code="http_200", cal="ok", iw=1, wm=960, st="ok", c={}, tape={"pending": 0})  # older shape
    # (peak %, rows in, rows out, busy ms), running counts one minute apart; the fourth row is a restart
    ticks = [
        (1.0, 0, 0, 0),
        (62.5, 6_000_000, 5_400_000, 42_000),
        (3.0, 6_600_000, 6_600_000, 48_000),
        (0.5, 10, 10, 1),
    ]
    for peak, n_in, n_out, busy in ticks:
        at[0] += dt.timedelta(minutes=1)
        led.add(
            "hb",
            ok=True,
            code="http_200",
            cal="ok",
            iw=1,
            wm=960,
            st="ok",
            c={},
            tape={"pending": 0, "peak_pct": peak, "rows_in": n_in, "rows_out": n_out, "busy_ms": busy},
        )
    text = "\n".join(report(tmp_path, day))
    assert (
        "tape_headroom ticks=4 buffer_peak_pct=62.5 rows_in_s_max=100000 rows_out_s_max=90000 writer_busy_pct_max=70"
        " flag=LOW" in text
    )


def test_p2_report_says_no_headroom_ticks_for_a_ledger_from_before_them(tmp_path: Path) -> None:
    led = Ledger(tmp_path / "p2", now=lambda: dt.datetime(2026, 12, 8, 15, 0, tzinfo=dt.UTC))
    led.add("hb", ok=True, code="http_200", cal="ok", iw=1, wm=960, st="ok", c={}, tape={"pending": 1})
    assert "tape_headroom ticks=0" in report(tmp_path, dt.date(2026, 12, 8))


def test_a_session_sealed_with_dropped_rows_pages_its_date_and_the_cause_that_dropped_most(tmp_path: Path) -> None:
    """The morning check (the 17:00 New York archive, after the seal): until now nothing paged a session that sealed
    with holes; the live drop check pages while it happens, and a missed or silenced page left no second chance."""
    from quantdesk_market_data.__main__ import _completeness_page

    pages = RecordingPages()
    r = TapeRecorder(tmp_path, pages=pages, free_bytes=lambda p: 10**12)
    rows(r, 5)
    r.flush()
    r._drop("2026-11-30", "backlog", 71_445)
    r._drop("2026-11-30", "late", 3)
    r.flush()  # the counts reach the dropped file
    assert r.seal("2026-11-30") is not None
    assert _completeness_page(pages, tmp_path) == ["2026-11-30", "backlog"]
    assert pages.fired_keys() == ["md-tape-incomplete"]
    assert pages.fired[0][2] == "tape_session_incomplete 2026-11-30 backlog"


def test_a_complete_session_resolves_the_completeness_page(tmp_path: Path) -> None:
    from quantdesk_market_data.__main__ import _completeness_page

    pages = RecordingPages()
    r = TapeRecorder(tmp_path, pages=pages, free_bytes=lambda p: 10**12)
    rows(r, 5)
    r.flush()
    assert r.seal("2026-11-30") is not None
    assert _completeness_page(pages, tmp_path) == [] and pages.fired == []
    assert [x[0] for x in pages.resolved] == ["md-tape-incomplete"]
    assert _completeness_page(pages, tmp_path / "none") == []  # no tape yet: nothing to say
