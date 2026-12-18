"""#46: a held calendar that ages or stops covering the days ahead is reported and paged, never dropped, and never
makes market-data `down` or stops it serving."""

from __future__ import annotations

import asyncio
import datetime as dt
from collections.abc import Callable
from pathlib import Path
from typing import Any

import httpx
import pytest
from quantdesk_core.clock import Calendar
from quantdesk_core.sanitise import is_page_safe

from quantdesk_market_data.api import make_app
from quantdesk_market_data.calendar_source import STALE_AFTER, CalendarStore
from quantdesk_market_data.calendar_watch import KEYS, MORNING_KEY, CalendarWatch
from quantdesk_market_data.pages import DatedPages
from quantdesk_market_data.service import CALENDAR_REFRESH_S, Service
from tests.helpers import T0, MockData, RecordingPages, iso, make_service
from tests.unit.test_calendar import SOURCE, rows
from tests.unit.test_pages import Phone

ET_OFFSET = dt.timedelta(hours=5)  # New York in December (EST)


def ny(y: int, m: int, d: int, hh: int, mm: int = 0, ss: int = 0) -> dt.datetime:
    """A New York wall time in December, as UTC."""
    return dt.datetime(y, m, d, hh, mm, ss, tzinfo=dt.UTC) + ET_OFFSET


class Now:
    def __init__(self, t: dt.datetime) -> None:
        self.t = t

    def __call__(self) -> dt.datetime:
        return self.t


def service_at(tmp_path: Path, now: Now, pages: Any = None) -> tuple[Service, RecordingPages]:
    """A service with a real calendar fetched at T0 (Mon 2026-11-30 10:00 New York) whose clocks all read `now`."""
    rec = RecordingPages()
    svc, _, _ = make_service(tmp_path, pages=rec)
    svc._now = now
    svc.calendar._now = now
    svc.calendar.fetched_at = T0
    svc.calendar_watch = CalendarWatch(svc.calendar, pages if pages is not None else rec, now, state(tmp_path))
    return svc, rec


def state(tmp_path: Path) -> Path:
    return tmp_path / "calendar-pages.json"


def restart(svc: Service, tmp_path: Path, pages: Any) -> CalendarWatch:
    """A new process: a new watch on the same state file."""
    svc.calendar_watch = CalendarWatch(svc.calendar, pages, svc._now, state(tmp_path))
    return svc.calendar_watch


STALE, UNCOVERED = KEYS["CALENDAR_STALE"], KEYS["CALENDAR_NOT_COVERED"]


def prios(pages: RecordingPages) -> list[tuple[str, int]]:
    return [(k.split(":")[0], p) for k, _, _, p in pages.fired]


def cal_check(svc: Service) -> dict[str, Any]:
    return next(c for c in svc.health()["checks"] if c["name"] == "calendar")


# ---- 1. the cadence -----------------------------------------------------------------------------------------------
async def test_a_refresh_at_24_h_plus_5_s_never_pages(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Every fetch takes 5 s. With a daily cadence the calendar was 24 h + 5 s old at the end of each regular refresh
    and every refresh would page CALENDAR_STALE; with a six-hour cadence 24 h is four missed refreshes, and a source
    that answers every time never pages."""
    assert STALE_AFTER.total_seconds() == 4 * CALENDAR_REFRESH_S
    now = Now(T0)
    pages = RecordingPages()
    svc, _ = service_at(tmp_path, now, pages=pages)
    seen: list[dict[str, Any]] = []
    waits: list[float] = []

    def tick() -> None:
        svc.calendar_watch.tick()
        seen.append(cal_check(svc))

    def handler(r: httpx.Request) -> httpx.Response:
        tick()  # just before the fetch: the calendar is as old as it gets on the regular cadence
        now.t += dt.timedelta(seconds=5)  # the fetch takes 5 s
        tick()  # the end of the fetch, before the new calendar is held
        return httpx.Response(
            200, json=rows(dt.date.fromisoformat(r.url.params["start"]), dt.date.fromisoformat(r.url.params["end"]))
        )

    async def sleep(s: float) -> None:
        waits.append(s)
        now.t += dt.timedelta(seconds=s)
        tick()
        if len(waits) >= 6:  # 0 h, 6 h, 12 h, 18 h, 24 h, 30 h (+ 5 s a fetch): past 24 h + 5 s
            raise asyncio.CancelledError

    store = CalendarStore(tmp_path / "c.json", SOURCE, client=MockData(handler).client, now=now)
    store.calendar, store.fetched_at = svc.calendar.calendar, T0 - dt.timedelta(seconds=5)
    svc.calendar = store
    svc.calendar_watch.store = store
    monkeypatch.setattr("quantdesk_market_data.service.asyncio.sleep", sleep)
    with pytest.raises(asyncio.CancelledError):
        await svc._calendar_loop()
    assert waits == [21_600.0] * 6
    assert now.t - T0 > dt.timedelta(hours=24, seconds=5)
    assert all(c["status"] == "ok" for c in seen) and len(seen) == 18
    assert pages.fired == [] and svc.calendar_watch.firing is None


# ---- 2. the health check ------------------------------------------------------------------------------------------
async def test_a_calendar_refreshed_25_hours_ago_reads_degraded_calendar_stale(tmp_path: Path) -> None:
    now = Now(T0 + dt.timedelta(hours=24) - dt.timedelta(seconds=1))
    svc, _ = service_at(tmp_path, now)
    await svc.gate.probe()
    svc.state.halts.on_subscription(True, True, T0 - dt.timedelta(hours=8))
    assert cal_check(svc)["status"] == "ok"  # just under the limit
    now.t = T0 + dt.timedelta(hours=25)
    svc.calendar.last_error = "CALENDAR_UNREACHABLE"  # every refresh since has failed
    c = cal_check(svc)
    assert (c["status"], c["code"]) == ("degraded", "CALENDAR_STALE")
    assert svc.health()["status"] == "degraded"
    doc = await svc.calendar_view(None, None)
    assert doc["age_s"] == 25 * 3600.0 and doc["fetched_at"] == T0.isoformat()
    assert doc["quality"] == {"ok": False, "codes": ["CALENDAR_STALE", "CALENDAR_UNREACHABLE"]}
    client = httpx.AsyncClient(transport=httpx.ASGITransport(app=make_app(svc)), base_url="http://md")
    r = await client.get("/calendar")  # still answered over HTTP: 200, with its age and quality
    assert r.status_code == 200 and r.json()["age_s"] == 25 * 3600.0 and r.json()["quality"]["ok"] is False
    assert r.json()["sessions"] and r.json()["covers"]["start"] == "2026-11-20"
    # fail closed: an unknown fetch time, or one in the future, is never fresh
    svc.calendar.fetched_at = None
    assert cal_check(svc)["code"] == "CALENDAR_STALE"
    svc.calendar.fetched_at = now.t + dt.timedelta(minutes=1)
    assert cal_check(svc)["code"] == "CALENDAR_STALE"
    # and a fresh one reads ok, with quality ok
    svc.calendar.fetched_at, svc.calendar.last_error = now.t - dt.timedelta(minutes=1), None
    doc = await svc.calendar_view(None, None)
    assert doc["quality"] == {"ok": True, "codes": []} and doc["age_s"] == 60.0
    assert cal_check(svc)["status"] == "ok"


def short_calendar(svc: Service, end: dt.date) -> None:
    start = dt.date(2026, 11, 20)
    svc.calendar.calendar = Calendar(rows(start, end), start, end)


async def test_a_calendar_not_covering_today_reads_down(tmp_path: Path) -> None:
    now = Now(T0)  # Monday 2026-11-30
    svc, _ = service_at(tmp_path, now)
    await svc.gate.probe()
    svc.state.halts.on_subscription(True, True, T0 - dt.timedelta(hours=8))
    short_calendar(svc, dt.date(2026, 12, 3))  # today and Tue, Wed, Thu: covered
    assert cal_check(svc)["status"] == "ok"
    short_calendar(svc, dt.date(2026, 12, 2))  # Thursday, the third session ahead, is not covered
    c = cal_check(svc)
    assert (c["status"], c["code"]) == ("down", "CALENDAR_NOT_COVERED")
    short_calendar(svc, dt.date(2026, 11, 27))  # not even today
    assert cal_check(svc)["code"] == "CALENDAR_NOT_COVERED"
    assert svc.health()["status"] == "degraded"  # never `down` for the calendar
    doc = await svc.calendar_view(dt.date(2026, 11, 23), dt.date(2026, 11, 27))  # a covered range still answers
    assert doc["quality"]["ok"] is False and doc["quality"]["codes"][0] == "CALENDAR_NOT_COVERED"


# ---- 3. it does not stop serving ----------------------------------------------------------------------------------
async def test_stale_calendar_still_serves_quotes(tmp_path: Path) -> None:
    now = Now(T0 + dt.timedelta(days=3))
    svc, _ = service_at(tmp_path, now)
    await svc.gate.probe()
    svc.state.halts.on_subscription(True, True, T0 - dt.timedelta(hours=8))
    assert cal_check(svc)["code"] == "CALENDAR_STALE"
    svc.require_serving()  # no CalendarError: a stale calendar is still a calendar
    svc.state.on_up("sip")
    q = {"T": "q", "S": "AAPL", "bp": 10.0, "ap": 10.02, "bs": 1, "as": 1, "c": ["R"], "z": "C", "t": iso(T0)}
    svc.state.on_events("sip", [q], T0)
    d = await svc.stock_quote("AAPL")
    assert d["source"] == "stream" and d["bid"] == 10.0


async def test_the_calendar_never_makes_health_503(tmp_path: Path) -> None:
    """The image HEALTHCHECK passes on 200 or 503 and the live job only on 200: a calendar must never make it 503."""
    now = Now(T0 + dt.timedelta(days=3))
    svc, _ = service_at(tmp_path, now)
    await svc.gate.probe()
    svc.state.halts.on_subscription(True, True, T0 - dt.timedelta(hours=8))
    client = httpx.AsyncClient(transport=httpx.ASGITransport(app=make_app(svc)), base_url="http://md")
    setups: tuple[Callable[[], object], ...] = (
        lambda: None,  # stale
        lambda: short_calendar(svc, dt.date(2026, 11, 27)),  # not covered (down as a check)
        lambda: setattr(svc.calendar, "calendar", None),  # none held at all
    )
    for setup in setups:
        setup()
        r = await client.get("/health")
        assert r.status_code == 200 and r.json()["status"] == "degraded"
        assert next(c for c in r.json()["checks"] if c["name"] == "calendar")["status"] != "ok"
    # any other check that is down still makes the service down: the calendar rule hides nothing else
    svc.gate.lost()
    assert (await client.get("/health")).status_code == 503


# ---- 4. pages -----------------------------------------------------------------------------------------------------
async def test_stale_calendar_pages_4_then_5_at_0900_then_resolves_on_refresh(tmp_path: Path) -> None:
    now = Now(T0)
    pages = RecordingPages()

    def today() -> dt.date:  # the New York date of the moving clock
        return (now.t - ET_OFFSET).date()

    svc, _ = service_at(tmp_path, now, pages=DatedPages(pages, today=today))
    w = svc.calendar_watch
    w.tick()
    now.t = ny(2026, 12, 1, 9, 0)  # Tuesday's 09:00 check: 23 h old, sound
    w.tick()
    assert pages.fired == []
    now.t = T0 + dt.timedelta(hours=24, seconds=1)  # Tue 10:00:01: stale
    for _ in range(20):  # every tick for ten minutes: one page
        w.tick()
        now.t += dt.timedelta(seconds=30)
    assert [(k, p) for k, _, _, p in pages.fired] == [(f"{STALE}:2026-12-01", 4)]
    now.t = ny(2026, 12, 2, 8, 59, 30)  # Wednesday before 09:00: nothing more
    w.tick()
    assert len(pages.fired) == 1
    now.t = ny(2026, 12, 2, 9, 0, 0)
    w.tick()
    now.t = ny(2026, 12, 2, 9, 0, 30)
    w.tick()
    assert [(k, p) for k, _, _, p in pages.fired][1:] == [(f"{MORNING_KEY}:2026-12-02", 5)]
    assert all(is_page_safe(f"{t} {m}") and "calendar_stale" in m for _, t, m, _ in pages.fired)
    svc.calendar.fetched_at = now.t  # a refresh succeeded
    w.tick()
    w.tick()
    resolved = [k for k, _, _ in pages.resolved]
    # each key on the New York date it was fired on, and nothing twice
    assert resolved[:2] == [f"{STALE}:2026-12-01", f"{MORNING_KEY}:2026-12-02"] and len(resolved) == len(set(resolved))
    assert w.firing is None


def test_a_recovery_on_a_later_day_reaches_the_owner_through_core_alerts(tmp_path: Path) -> None:
    """Through core's real Alerts: the page fired on one New York date is resolved on a later one."""
    phone = Phone(tmp_path, day=dt.date(2026, 12, 1))
    now = Now(ny(2026, 12, 1, 20, 0))  # Tuesday evening: stale, after the morning window
    svc, _ = service_at(tmp_path / "svc", now, pages=phone.pages)
    svc.calendar_watch.tick()
    assert len(phone.bodies) == 1 and "calendar_stale" in phone.bodies[0].lower()
    phone.day, now.t = dt.date(2026, 12, 2), ny(2026, 12, 2, 7, 0)  # Wednesday, before 09:00
    svc.calendar.fetched_at = now.t
    svc.calendar_watch.tick()
    assert len(phone.bodies) == 2 and "recovered" in phone.bodies[1].lower()


async def test_no_0900_page_on_a_holiday(tmp_path: Path) -> None:
    pages = RecordingPages()
    now = Now(ny(2026, 12, 24, 20, 0))  # Thursday evening, stale since the 23rd
    svc, _ = service_at(tmp_path, now, pages=pages)
    svc.calendar.fetched_at = ny(2026, 12, 23, 10, 0)
    w = svc.calendar_watch
    w.tick()
    assert [p for *_, p in pages.fired] == [4]
    for day in (25, 26, 27):  # Christmas (a holiday in the held calendar), Saturday, Sunday
        for hh, mm in ((9, 0), (9, 0), (12, 0)):
            now.t = ny(2026, 12, day, hh, mm)
            w.tick()
    assert [p for *_, p in pages.fired] == [4]
    now.t = ny(2026, 12, 28, 9, 0)  # Monday: a session day
    w.tick()
    assert [p for *_, p in pages.fired] == [4, 5]


async def test_an_uncovered_weekend_never_pages_at_0900(tmp_path: Path) -> None:
    """Core refuses a weekend session row, so an uncovered Saturday or Sunday is never a session day."""
    pages = RecordingPages()
    now = Now(ny(2026, 12, 4, 20, 0))  # Friday evening: the calendar ends today
    svc, _ = service_at(tmp_path, now, pages=pages)
    short_calendar(svc, dt.date(2026, 12, 4))
    svc.calendar.fetched_at = now.t  # fresh, but not covering
    svc.calendar_watch.tick()
    for day in (5, 6):
        now.t = ny(2026, 12, day, 9, 0)
        svc.calendar.fetched_at = now.t
        svc.calendar_watch.tick()
    assert prios(pages) == [(UNCOVERED, 4)]


async def test_an_uncovered_weekday_pages_at_0900(tmp_path: Path) -> None:
    pages = RecordingPages()
    now = Now(ny(2026, 12, 7, 9, 0))  # Monday, a day the held calendar does not cover
    svc, _ = service_at(tmp_path, now, pages=pages)
    short_calendar(svc, dt.date(2026, 12, 4))
    svc.calendar.fetched_at = now.t
    svc.calendar_watch.tick()
    assert prios(pages) == [(UNCOVERED, 4), (MORNING_KEY, 5)]
    assert pages.fired[1][2].split()[0] == "calendar_not_covered"


async def test_rows_ending_early_still_page_at_0900_on_a_weekday(tmp_path: Path) -> None:
    """A held calendar whose range runs on but whose session rows stopped: the weekdays after the last row are not a
    run of holidays."""
    pages = RecordingPages()
    now = Now(ny(2026, 12, 8, 9, 0))  # Tuesday
    svc, _ = service_at(tmp_path, now, pages=pages)
    start = dt.date(2026, 11, 20)
    svc.calendar.calendar = Calendar(rows(start, dt.date(2026, 12, 4)), start, dt.date(2027, 12, 31))
    svc.calendar.fetched_at = ny(2026, 12, 4, 10, 0)
    svc.calendar_watch.tick()
    assert prios(pages) == [(UNCOVERED, 4), (MORNING_KEY, 5)]


async def test_a_reply_ending_before_three_sessions_ahead_is_a_failed_refresh(tmp_path: Path) -> None:
    """The source claims the whole range but its rows stop: refused, the held calendar and its fetched_at stay."""
    now = Now(T0)  # Monday 2026-11-30

    def handler(r: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=rows(dt.date(2026, 11, 20), dt.date(2026, 12, 2)))  # Tue, Wed: two only

    store = CalendarStore(tmp_path / "c.json", SOURCE, client=MockData(handler).client, now=now)
    held = Calendar(rows(dt.date(2026, 11, 20), dt.date(2027, 1, 31)), dt.date(2026, 11, 20), dt.date(2027, 1, 31))
    store.calendar, store.fetched_at = held, T0 - dt.timedelta(hours=7)
    assert not await store.refresh()
    assert store.last_error == "CALENDAR_NOT_COVERED"
    assert store.calendar is held and store.fetched_at == T0 - dt.timedelta(hours=7)
    # the same rows reaching Thursday are taken
    store._client = MockData(
        lambda r: httpx.Response(200, json=rows(dt.date(2026, 11, 20), dt.date(2026, 12, 3)))
    ).client
    assert await store.refresh() and store.fetched_at == T0


async def test_a_restart_at_1100_while_stale_never_sends_priority_5(tmp_path: Path) -> None:
    """A lost priority-5 page closes the entitlement gate; mid-session that would stop quotes."""
    pages = RecordingPages()
    now = Now(ny(2026, 12, 2, 11, 0))  # Wednesday 11:00, stale, the process just started
    svc, _ = service_at(tmp_path, now, pages=pages)
    svc.calendar_watch.tick()
    assert prios(pages) == [(STALE, 4)]
    w = restart(svc, tmp_path, pages)  # and a restart later in the session
    state(tmp_path).unlink()  # even with the state lost
    w = restart(svc, tmp_path, pages)
    now.t = ny(2026, 12, 2, 13, 0)
    w.tick()
    assert all(p == 4 for _, p in prios(pages))


async def test_priority_5_ends_at_0930(tmp_path: Path) -> None:
    for t, expected in ((dt.time(9, 29, 59), 5), (dt.time(9, 30), 4)):
        pages = RecordingPages()
        now = Now(ny(2026, 12, 2, 8, 0))
        svc, _ = service_at(tmp_path / t.isoformat(), now, pages=pages)
        svc.calendar_watch.tick()  # stale already at 08:00: the priority-4 page
        now.t = ny(2026, 12, 2, t.hour, t.minute, t.second)
        svc.calendar_watch.tick()
        assert prios(pages) == [(STALE, 4), (MORNING_KEY, expected)]


async def test_the_morning_check_ends_at_1600(tmp_path: Path) -> None:
    for t, sent in ((dt.time(15, 59, 59), True), (dt.time(16, 0), False)):
        pages = RecordingPages()
        now = Now(ny(2026, 12, 2, 8, 0))
        svc, _ = service_at(tmp_path / t.isoformat(), now, pages=pages)
        svc.calendar_watch.tick()
        now.t = ny(2026, 12, 2, t.hour, t.minute, t.second)
        svc.calendar_watch.tick()
        assert prios(pages) == [(STALE, 4)] + ([(MORNING_KEY, 4)] if sent else [])


async def test_the_morning_page_is_sent_once_a_day_across_restarts(tmp_path: Path) -> None:
    pages = RecordingPages()
    now = Now(ny(2026, 12, 2, 9, 0))
    svc, _ = service_at(tmp_path, now, pages=pages)
    svc.calendar_watch.tick()
    assert prios(pages) == [(STALE, 4), (MORNING_KEY, 5)]
    for mm in (5, 10, 20):  # three restarts inside the window
        now.t = ny(2026, 12, 2, 9, mm)
        restart(svc, tmp_path, pages).tick()
    assert len(pages.fired) == 2
    now.t = ny(2026, 12, 3, 9, 0)  # the next day pages again
    restart(svc, tmp_path, pages).tick()
    assert prios(pages)[2:] == [(MORNING_KEY, 5)]


async def test_two_restarts_while_stale_send_one_priority_4_page(tmp_path: Path) -> None:
    pages = RecordingPages()
    now = Now(ny(2026, 12, 2, 18, 0))
    svc, _ = service_at(tmp_path, now, pages=pages)
    svc.calendar_watch.tick()
    for hh in (19, 20):
        now.t = ny(2026, 12, 2, hh, 0)
        restart(svc, tmp_path, pages).tick()
    assert prios(pages) == [(STALE, 4)]


async def test_a_recovery_after_a_restart_resolves_the_earlier_pages(tmp_path: Path) -> None:
    pages = RecordingPages()
    now = Now(ny(2026, 12, 1, 18, 0))  # stale on Tuesday
    svc, _ = service_at(tmp_path, now, pages=pages)
    svc.calendar_watch.tick()
    now.t = ny(2026, 12, 2, 9, 0)  # Wednesday's morning page
    svc.calendar_watch.tick()
    now.t = ny(2026, 12, 2, 12, 0)
    svc.calendar.fetched_at = now.t  # the first refresh after a restart succeeds
    restart(svc, tmp_path, pages).tick()
    assert {STALE, MORNING_KEY} <= {k for k, _, _ in pages.resolved}  # both, though fired before the restart


async def test_a_recovery_resolves_the_dated_keys_of_the_last_two_days(tmp_path: Path) -> None:
    """With the state file lost, a recovery still reaches the dated keys of today and the two days before."""
    pages = RecordingPages()

    now = Now(ny(2026, 12, 1, 18, 0))

    def today() -> dt.date:
        return (now.t - ET_OFFSET).date()

    dated = DatedPages(pages, today=today)
    svc, _ = service_at(tmp_path, now, pages=dated)
    svc.calendar_watch.tick()
    now.t = ny(2026, 12, 3, 12, 0)
    w = restart(svc, tmp_path, dated)
    w._fired = []  # what the state file said is gone, the incident is still known
    svc.calendar.fetched_at = now.t
    w.tick()
    assert f"{STALE}:2026-12-01" in [k for k, _, _ in pages.resolved]


async def test_stale_then_uncovered_pages_again(tmp_path: Path) -> None:
    pages = RecordingPages()
    now = Now(ny(2026, 12, 2, 18, 0))
    svc, _ = service_at(tmp_path, now, pages=pages)
    svc.calendar_watch.tick()
    short_calendar(svc, dt.date(2026, 12, 4))  # Thursday on, the third session ahead is not covered
    now.t = ny(2026, 12, 2, 18, 30)
    svc.calendar_watch.tick()
    svc.calendar_watch.tick()
    short_calendar(svc, dt.date(2027, 1, 31))  # better again (stale only): no page
    svc.calendar_watch.tick()
    assert prios(pages) == [(STALE, 4), (UNCOVERED, 4)]


async def test_no_calendar_held_pages_nothing_here(tmp_path: Path) -> None:
    """With none held the service is in `calendar: degraded` (no data served, /health says so); the watch adds no
    page, or a deployment with no calendar source would page every morning."""
    pages = RecordingPages()
    now = Now(ny(2026, 12, 1, 9, 0))
    svc, _ = service_at(tmp_path, now, pages=pages)
    svc.calendar.calendar = None
    svc.calendar_watch.tick()
    assert pages.fired == [] and pages.resolved == []


# ---- 5. boundaries ------------------------------------------------------------------------------------------------
def test_stale_means_strictly_more_than_24_h(tmp_path: Path) -> None:
    now = Now(T0)
    svc, _ = service_at(tmp_path, now)
    for delta, stale in ((-1, False), (0, False), (1, True)):
        now.t = T0 + dt.timedelta(hours=24, seconds=delta)
        assert svc.calendar.is_stale(now.t) is stale and ("CALENDAR_STALE" in svc.calendar.problems(now.t)) is stale


def test_coverage_reads_the_new_york_date_at_2330(tmp_path: Path) -> None:
    """Monday 23:30 New York is Tuesday in UTC. Ending Thursday covers Monday's next three sessions, not Tuesday's."""
    now = Now(ny(2026, 11, 30, 23, 30))
    svc, _ = service_at(tmp_path, now)
    svc.calendar.fetched_at = now.t
    short_calendar(svc, dt.date(2026, 12, 3))
    assert svc.calendar.problems(now.t) == []


def test_a_long_holiday_run_inside_two_weeks_still_covers(tmp_path: Path) -> None:
    """Nine closed days after today, then sessions on the 10th, 11th and 14th: found within the 14-day search."""
    now = Now(T0)
    svc, _ = service_at(tmp_path, now)
    start, end = dt.date(2026, 11, 20), dt.date(2027, 1, 31)
    closed = {dt.date(2026, 12, d) for d in range(1, 10)}
    svc.calendar.calendar = Calendar(
        [r for r in rows(start, end) if dt.date.fromisoformat(r["date"]) not in closed], start, end
    )
    assert svc.calendar.problems(now.t) == []


def test_a_calendar_that_starts_after_today_is_not_covered(tmp_path: Path) -> None:
    now = Now(T0)
    svc, _ = service_at(tmp_path, now)
    start, end = dt.date(2026, 12, 1), dt.date(2027, 1, 31)
    svc.calendar.calendar = Calendar(rows(start, end), start, end)
    assert svc.calendar.problems(now.t) == ["CALENDAR_NOT_COVERED"]


async def test_the_last_refresh_failure_is_listed_once(tmp_path: Path) -> None:
    now = Now(T0 + dt.timedelta(days=2))
    svc, _ = service_at(tmp_path, now)
    await svc.gate.probe()
    short_calendar(svc, dt.date(2026, 12, 3))  # not covering Wednesday's next three sessions
    svc.calendar.last_error = "CALENDAR_NOT_COVERED"  # the refresh failed for the same reason
    doc = await svc.calendar_view(dt.date(2026, 11, 30), dt.date(2026, 12, 1))
    assert doc["quality"]["codes"] == ["CALENDAR_NOT_COVERED", "CALENDAR_STALE"]
