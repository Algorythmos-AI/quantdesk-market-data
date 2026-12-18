"""The broker calendar, validated through core's Calendar. No fallback: no weekday guess, no bundled calendar."""

from __future__ import annotations

import asyncio
import datetime as dt
import json
from pathlib import Path
from typing import Any

import httpx
import pytest
from quantdesk_core.clock import CalendarError

from quantdesk_market_data.calendar_source import CalendarStore, check_url
from tests.helpers import T0, MockData, make_service

TODAY = dt.date(2026, 11, 30)
SOURCE = "https://calendar.example/v2/calendar"


def rows(
    start: dt.date = TODAY - dt.timedelta(days=10), end: dt.date = TODAY + dt.timedelta(days=400)
) -> list[dict[str, Any]]:
    out, d = [], start
    holidays = {dt.date(2026, 12, 25), dt.date(2027, 1, 1)}
    while d <= end:
        if d.weekday() < 5 and d not in holidays:
            half = d == dt.date(2026, 11, 27) or d == dt.date(2026, 12, 24)
            out.append(
                {
                    "date": d.isoformat(),
                    "open": "09:30",
                    "close": "13:00" if half else "16:00",
                    "session_open": "0400",
                    "session_close": "2000",
                    "settlement_date": d.isoformat(),
                }
            )
        d += dt.timedelta(days=1)
    return out


def store(tmp_path: Path, handler: Any, now: dt.datetime = T0) -> CalendarStore:
    return CalendarStore(tmp_path / "cal.json", SOURCE, client=MockData(handler).client, now=lambda: now)


async def test_a_valid_broker_calendar_is_loaded_through_core_and_cached(tmp_path: Path) -> None:
    s = store(tmp_path, lambda r: httpx.Response(200, json=rows()))
    assert await s.refresh()
    assert s.calendar is not None
    sess = s.calendar.session_for(dt.date(2026, 12, 24))
    assert sess is not None and sess.half_day
    assert s.calendar.session_for(dt.date(2026, 12, 25)) is None  # a holiday inside the covered range: closed
    assert (tmp_path / "cal.json").exists()


async def test_by_default_there_is_no_calendar_source_and_no_request_is_made(tmp_path: Path) -> None:
    mock = MockData(lambda r: httpx.Response(200, json=rows()))
    s = CalendarStore(tmp_path / "cal.json", None, client=mock.client, now=lambda: T0)
    assert not await s.refresh()
    assert s.calendar is None and s.last_error == "CALENDAR_NO_SOURCE" and mock.requests == []


async def test_no_credential_is_ever_sent_to_a_calendar_source(tmp_path: Path) -> None:
    mock = MockData(lambda r: httpx.Response(200, json=rows()))
    s = CalendarStore(tmp_path / "cal.json", SOURCE, client=mock.client, now=lambda: T0)
    assert await s.refresh()
    sent = {k.lower() for k in mock.requests[0].headers}
    assert not {k for k in sent if "apca" in k or "key" in k or "secret" in k or "authorization" in k}


async def test_the_calendar_source_must_be_plain_https() -> None:
    for bad in ("http://calendar.example/c", "https://u:p@calendar.example/c", "https://calendar.example/c?key=1"):
        with pytest.raises(ValueError, match="https"):
            check_url(bad)


async def test_m4_a_weekend_session_row_invalidates_the_whole_calendar(tmp_path: Path) -> None:
    bad = [*rows(), {"date": "2026-12-05", "open": "09:30", "close": "16:00"}]  # a Saturday
    s = store(tmp_path, lambda r: httpx.Response(200, json=bad))
    assert not await s.refresh()
    assert s.calendar is None and s.last_error == "CALENDAR_INVALID"


async def test_m4_a_cached_calendar_that_does_not_reach_the_days_ahead_is_refused(tmp_path: Path) -> None:
    short = rows(end=TODAY + dt.timedelta(days=1))
    doc = {
        "fetched_at": T0.isoformat(),
        "start": (TODAY - dt.timedelta(days=10)).isoformat(),
        "end": (TODAY + dt.timedelta(days=1)).isoformat(),
        "rows": short,
    }
    (tmp_path / "cal.json").write_text(json.dumps(doc))
    s = store(tmp_path, lambda r: httpx.Response(403))
    assert not s.load_cache() and s.calendar is None


async def test_m4_a_date_outside_the_covered_range_raises_never_a_weekday_guess(tmp_path: Path) -> None:
    s = store(tmp_path, lambda r: httpx.Response(200, json=rows()))
    await s.refresh()
    assert s.calendar is not None
    with pytest.raises(CalendarError):
        s.calendar.session_for(dt.date(2035, 1, 3))
    with pytest.raises(CalendarError):
        s.view(dt.date(2035, 1, 1), dt.date(2035, 1, 5))


@pytest.mark.parametrize(
    "handler", [lambda r: httpx.Response(403), lambda r: httpx.Response(401), lambda r: httpx.Response(500)]
)
async def test_an_unreachable_or_refused_calendar_leaves_none_loaded_with_a_reason(
    tmp_path: Path, handler: Any
) -> None:
    s = store(tmp_path, handler)
    assert not await s.refresh()
    assert s.calendar is None and (s.last_error or "").startswith("CALENDAR_HTTP_")


async def test_a_transport_failure_is_reported_not_raised(tmp_path: Path) -> None:
    def boom(r: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("proxy denied")

    s = store(tmp_path, boom)
    assert not await s.refresh() and s.last_error == "CALENDAR_UNREACHABLE"


async def test_garbled_rows_are_refused(tmp_path: Path) -> None:
    for payload in (
        {"not": "a list"},
        [1, 2],
        [{"date": "2026-12-01"}],
        [{"date": "2026-12-01", "open": "16:00", "close": "09:30"}],
    ):
        s = store(tmp_path, lambda r, p=payload: httpx.Response(200, json=p))
        assert not await s.refresh() and s.calendar is None


async def test_a_good_cache_is_reused_for_a_week_then_not(tmp_path: Path) -> None:
    s = store(tmp_path, lambda r: httpx.Response(200, json=rows()))
    await s.refresh()
    fresh = store(tmp_path, lambda r: httpx.Response(403), now=T0 + dt.timedelta(days=6))
    assert fresh.load_cache() and fresh.calendar is not None
    stale = store(tmp_path, lambda r: httpx.Response(403), now=T0 + dt.timedelta(days=8))
    assert not stale.load_cache() and stale.calendar is None


async def test_a_tampered_cache_is_not_trusted(tmp_path: Path) -> None:
    s = store(tmp_path, lambda r: httpx.Response(200, json=rows()))
    await s.refresh()
    doc = json.loads((tmp_path / "cal.json").read_text())
    doc["rows"].append({"date": "2026-12-06", "open": "09:30", "close": "16:00"})  # a Sunday
    (tmp_path / "cal.json").write_text(json.dumps(doc))
    again = store(tmp_path, lambda r: httpx.Response(403))
    assert not again.load_cache()


async def test_the_api_view_lists_sessions_with_half_days(tmp_path: Path) -> None:
    s = store(tmp_path, lambda r: httpx.Response(200, json=rows()))
    await s.refresh()
    v = s.view(dt.date(2026, 12, 23), dt.date(2026, 12, 28))
    assert [x["date"] for x in v["sessions"]] == ["2026-12-23", "2026-12-24", "2026-12-28"]
    assert [x["half_day"] for x in v["sessions"]] == [False, True, False]
    assert v["sessions"][0]["open"] == "2026-12-23T09:30:00-05:00"


async def test_calendar_unavailable_until_one_is_validated(tmp_path: Path) -> None:
    svc, _, _ = make_service(tmp_path, calendar=False)
    await svc.gate.probe()
    with pytest.raises(CalendarError, match="CALENDAR_UNAVAILABLE"):
        await svc.calendar_view(None, None)


def test_plain_http_is_allowed_only_for_an_allow_listed_internal_host() -> None:
    assert check_url("http://execution:8000/calendar", ["execution"]) == "http://execution:8000/calendar"
    for bad in (
        "http://execution:8000/calendar",
        "http://evil:8000/calendar",
        "http://execution.evil.com/c",
        "ftp://execution/c",
        "http://u:p@execution/c",
        "http://execution/c?key=1",
    ):
        with pytest.raises(ValueError, match="https"):
            check_url(bad, ["execution"] if bad != "http://execution:8000/calendar" else [])


async def test_the_internal_relay_is_read_without_a_credential_and_validated_through_core(tmp_path: Path) -> None:
    mock = MockData(lambda r: httpx.Response(200, json=rows()))
    s = CalendarStore(
        tmp_path / "c.json",
        "http://execution:8000/calendar",
        internal_hosts=["execution"],
        client=mock.client,
        now=lambda: T0,
    )
    assert await s.refresh() and s.calendar is not None
    assert not [k for k in mock.requests[0].headers if "apca" in k.lower() or k.lower() == "authorization"]
    bad = MockData(
        lambda r: httpx.Response(200, json=[*rows(), {"date": "2026-12-05", "open": "09:30", "close": "16:00"}])
    )
    s2 = CalendarStore(
        tmp_path / "c2.json",
        "http://execution:8000/calendar",
        internal_hosts=["execution"],
        client=bad.client,
        now=lambda: T0,
    )
    assert not await s2.refresh() and s2.calendar is None


# ---- the refresh loop's cadence (a fake clock: every sleep is recorded and moves the clock, nothing waits) ----
class LoopClock:
    """The loop's `asyncio.sleep` double: records each wait, advances the clock by it, and ends the loop after
    `stop_after` waits."""

    def __init__(self, stop_after: int) -> None:
        self.t = 0.0
        self.waits: list[float] = []
        self._stop_after = stop_after

    async def sleep(self, s: float) -> None:
        self.waits.append(s)
        self.t += s
        if len(self.waits) >= self._stop_after:
            raise asyncio.CancelledError


async def run_calendar_loop(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, answers: list[int], stop_after: int
) -> tuple[LoopClock, list[float], Any]:
    """Run the service's calendar loop against a source that answers `answers` in turn (the last one repeats).
    Returns the clock, the clock time of every fetch, and the service."""
    clock = LoopClock(stop_after)
    fetched_at: list[float] = []

    def handler(r: httpx.Request) -> httpx.Response:
        status = answers[min(len(fetched_at), len(answers) - 1)]
        fetched_at.append(clock.t)
        return httpx.Response(status, json=rows() if status == 200 else {})

    svc, _, _ = make_service(tmp_path, calendar=False)
    svc.calendar = store(tmp_path, handler)
    monkeypatch.setattr("quantdesk_market_data.service.asyncio.sleep", clock.sleep)
    with pytest.raises(asyncio.CancelledError):
        await svc._calendar_loop()
    return clock, fetched_at, svc


async def test_a_failed_calendar_fetch_is_retried_after_60_s_not_an_hour(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clock, fetched_at, svc = await run_calendar_loop(tmp_path, monkeypatch, [503, 200], stop_after=2)
    assert fetched_at == [0.0, 60.0]  # the second fetch is one minute after the failed one
    assert svc.calendar.calendar is not None  # and the calendar is back a minute after the source is


async def test_calendar_retries_back_off_to_a_cap_of_five_minutes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock, fetched_at, _ = await run_calendar_loop(tmp_path, monkeypatch, [503], stop_after=6)
    assert clock.waits == [60.0, 120.0, 240.0, 300.0, 300.0, 300.0]  # never faster than a minute, never slower than 5
    assert len(fetched_at) == 6


async def test_after_a_success_the_calendar_refresh_returns_to_the_six_hour_cadence(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock, _, _ = await run_calendar_loop(tmp_path, monkeypatch, [503, 503, 200, 503, 200, 200], stop_after=6)
    # two failures, a success (six hours), a failure that starts again at one minute, then the six-hour cadence
    assert clock.waits == [60.0, 120.0, 21_600.0, 60.0, 21_600.0, 21_600.0]


async def test_calendar_retries_spend_no_rest_budget_and_nothing_is_served_meanwhile(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clock, fetched_at, svc = await run_calendar_loop(tmp_path, monkeypatch, [503], stop_after=20)
    assert len(fetched_at) == 20
    assert svc.budget.granted_total == 0 and svc.rest.requests_sent == 0  # the calendar source is not the data host
    assert svc.calendar_degraded
    await svc.gate.probe()
    with pytest.raises(CalendarError):  # entitlement proven, still no calendar: no data
        svc.require_serving()


async def test_a_calendar_loop_iteration_that_raises_is_retried_on_the_failure_cadence(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = LoopClock(stop_after=3)
    svc, _, _ = make_service(tmp_path, calendar=False)

    async def broken() -> bool:
        raise RuntimeError("bug")

    svc.calendar.refresh = broken  # type: ignore[method-assign]
    monkeypatch.setattr("quantdesk_market_data.service.asyncio.sleep", clock.sleep)
    with pytest.raises(asyncio.CancelledError):
        await svc._calendar_loop()
    assert clock.waits == [60.0, 120.0, 240.0]
