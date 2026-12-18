"""The broker's session calendar, fetched and validated through core's `Calendar` (M4).

Alpaca serves `/v2/calendar` on the TRADING host only (api.alpaca.markets), never on the data host. Market-data's
egress is the data hosts alone and its key is the data-only key, so it has no way to read that route, and by default
it has no calendar source at all: `/calendar` answers 503 CALENDAR_UNAVAILABLE and the service reports itself
degraded (docs/alpaca-facts.md, "Open"). `QD_MD_CALENDAR_URL`, when the owner sets it, names an https source of the
same row shape (`date`, `open`, `close`); NO credential is ever sent to it. No fallback: no weekday guess, no bundled
calendar. A good fetch is cached on disk and reused for up to a week only while it still covers the days ahead.

A calendar held in memory is kept while refreshes fail (no fallback replaces it), so its age is reported: older than
`STALE_AFTER` (four missed six-hourly refreshes) it is `CALENDAR_STALE`, and one that does not reach today and the next
`SESSIONS_AHEAD` sessions is `CALENDAR_NOT_COVERED` (`problems`). Neither stops it being used.
"""

from __future__ import annotations

import datetime as dt
import json
from collections.abc import Callable, Collection
from pathlib import Path
from typing import Any, Final
from urllib.parse import urlsplit

import httpx
from quantdesk_core.clock import ET, Calendar, CalendarError

from quantdesk_market_data.errors import UpstreamError

CACHE_MAX_AGE: Final = dt.timedelta(days=7)
LOOK_BACK_DAYS: Final = 10
LOOK_AHEAD_DAYS: Final = 400
MIN_DAYS_AHEAD: Final = 3
STALE_AFTER: Final = dt.timedelta(hours=24)  # a held calendar older than this is CALENDAR_STALE
SESSIONS_AHEAD: Final = 3  # a held calendar must reach today and this many sessions after it
SESSION_SEARCH_DAYS: Final = 14  # no three sessions within two weeks is read as not covered, never as fine


def check_url(url: str, internal_hosts: Collection[str] = ()) -> str:
    """A plain https URL, or plain http ONLY for a host in `internal_hosts` (execution's relay on qd-internal)."""
    u = urlsplit(url)
    plain_ok = u.scheme == "https" or (u.scheme == "http" and (u.hostname or "") in set(internal_hosts))
    if not plain_ok or not u.hostname or u.username or u.password or u.query or u.fragment:
        raise ValueError("the calendar URL must be a plain https URL (http only for an allow-listed internal host)")
    return url


class CalendarStore:
    def __init__(
        self,
        cache: Path,
        url: str | None,
        *,
        internal_hosts: Collection[str] = (),
        client: httpx.AsyncClient | None = None,
        now: Callable[[], dt.datetime] = lambda: dt.datetime.now(dt.UTC),
    ) -> None:
        self.cache = cache
        self.url = check_url(url, internal_hosts) if url else None
        self._client = client or httpx.AsyncClient(timeout=10.0, follow_redirects=False)
        self._now = now
        self.calendar: Calendar | None = None
        self.fetched_at: dt.datetime | None = None
        self.last_error: str | None = None

    async def aclose(self) -> None:
        await self._client.aclose()

    def _build(self, rows: list[dict[str, Any]], start: dt.date, end: dt.date, today: dt.date) -> Calendar:
        """`today` is the New York date. A reply whose session rows stop before today's next SESSIONS_AHEAD sessions
        is refused (a failed refresh: the held calendar and its `fetched_at` stay), whatever range it claims."""
        cal = Calendar(rows, start, end)  # raises CalendarError on any invalid row
        if not cal.covers(today) or not cal.covers(today + dt.timedelta(days=MIN_DAYS_AHEAD)):
            raise CalendarError("CALENDAR_NOT_COVERED", "the calendar does not reach the days ahead")
        if not any(r.get("date") for r in rows):
            raise CalendarError("CALENDAR_INVALID", "no sessions at all")
        if not covers_ahead(cal, today):
            raise CalendarError("CALENDAR_NOT_COVERED", "the sessions stop before the days ahead")
        return cal

    async def refresh(self) -> bool:
        """Fetch, validate, cache. False (with `last_error` a reason code) when it could not; the old calendar, if
        any and still valid, stays."""
        if self.url is None:
            self.last_error = "CALENDAR_NO_SOURCE"
            return False
        today = self._now().astimezone(dt.UTC).date()
        start, end = today - dt.timedelta(days=LOOK_BACK_DAYS), today + dt.timedelta(days=LOOK_AHEAD_DAYS)
        try:
            r = await self._client.get(self.url, params={"start": start.isoformat(), "end": end.isoformat()})
            if r.status_code != 200:
                raise UpstreamError(f"CALENDAR_HTTP_{r.status_code}")
            rows = r.json()
            if not isinstance(rows, list) or not all(isinstance(x, dict) for x in rows):
                raise UpstreamError("CALENDAR_SHAPE")
            cal = self._build(rows, start, end, self._now().astimezone(ET).date())
        except (httpx.HTTPError, ValueError):
            self.last_error = "CALENDAR_UNREACHABLE"
            return False
        except (UpstreamError, CalendarError) as e:
            self.last_error = str(e.codes[0])
            return False
        self.calendar, self.fetched_at, self.last_error = cal, self._now(), None
        self._write(rows, start, end)
        return True

    def _write(self, rows: list[dict[str, Any]], start: dt.date, end: dt.date) -> None:
        doc = {"fetched_at": self._now().isoformat(), "start": start.isoformat(), "end": end.isoformat(), "rows": rows}
        try:
            self.cache.parent.mkdir(parents=True, exist_ok=True)
            tmp = self.cache.with_suffix(".tmp")
            tmp.write_text(json.dumps(doc), encoding="utf-8")
            tmp.replace(self.cache)
        except OSError:
            pass  # a cache that cannot be written is not an error; the calendar in memory is valid

    def load_cache(self) -> bool:
        """The last good fetch, when it is under a week old and still covers today and the days ahead."""
        try:
            doc = json.loads(self.cache.read_text(encoding="utf-8"))
            fetched = dt.datetime.fromisoformat(doc["fetched_at"])
            if self._now() - fetched > CACHE_MAX_AGE:
                return False
            cal = self._build(
                doc["rows"],
                dt.date.fromisoformat(doc["start"]),
                dt.date.fromisoformat(doc["end"]),
                self._now().astimezone(ET).date(),
            )
        except (OSError, ValueError, KeyError, TypeError, CalendarError):
            return False
        self.calendar, self.fetched_at = cal, fetched
        return True

    def age_s(self, now: dt.datetime) -> float | None:
        """Seconds since the held calendar was fetched; None when none was."""
        return None if self.fetched_at is None else (now - self.fetched_at).total_seconds()

    def is_stale(self, now: dt.datetime) -> bool:
        """Older than STALE_AFTER. An unknown fetch time, or one in the future, is stale too: never read as fresh."""
        age = self.age_s(now)
        return age is None or age < 0 or age > STALE_AFTER.total_seconds()

    def problems(self, now: dt.datetime) -> list[str]:
        """The held calendar's reason codes, worst first; empty when it is sound. None held: CALENDAR_UNAVAILABLE."""
        if self.calendar is None:
            return ["CALENDAR_UNAVAILABLE"]
        codes = []
        if not covers_ahead(self.calendar, now.astimezone(ET).date()):
            codes.append("CALENDAR_NOT_COVERED")
        if self.is_stale(now):
            codes.append("CALENDAR_STALE")
        return codes

    def view(self, start: dt.date, end: dt.date) -> dict[str, Any]:
        """The validated sessions in [start, end] for the API. Raises CalendarError if the range is not covered or no
        calendar is loaded."""
        if self.calendar is None:
            raise CalendarError("CALENDAR_UNAVAILABLE", self.last_error or "no calendar loaded")
        if end < start or (end - start).days > 400:
            raise CalendarError("CALENDAR_RANGE", "a range of at most 400 days")
        sessions = []
        d = start
        while d <= end:
            s = self.calendar.session_for(d)  # raises outside the covered range
            if s is not None:
                sessions.append(
                    {
                        "date": d.isoformat(),
                        "open": s.open.isoformat(),
                        "close": s.close.isoformat(),
                        "half_day": s.half_day,
                    }
                )
            d += dt.timedelta(days=1)
        return {
            "covers": {"start": self.calendar.start.isoformat(), "end": self.calendar.end.isoformat()},
            "fetched_at": self.fetched_at.isoformat() if self.fetched_at else None,
            "sessions": sessions,
        }


def covers_ahead(cal: Calendar, today: dt.date) -> bool:
    """`cal` covers `today` (a New York date) and has SESSIONS_AHEAD sessions within SESSION_SEARCH_DAYS after it."""
    try:
        cal.session_for(today)  # raises when today is outside the range (one that starts later, or ended)
        found, d = 0, today
        for _ in range(SESSION_SEARCH_DAYS):
            d += dt.timedelta(days=1)
            if cal.session_for(d) is not None:
                found += 1
                if found >= SESSIONS_AHEAD:
                    return True
    except CalendarError:
        return False
    return False


def last_session(cal: Calendar) -> dt.date | None:
    """The last date with a session row in `cal`'s range."""
    d = cal.end
    while d >= cal.start:
        if cal.session_for(d) is not None:
            return d
        d -= dt.timedelta(days=1)
    return None


def is_session_day(cal: Calendar, day: dt.date) -> bool:
    """For paging only. A weekend is never a session (core refuses a weekend row). A weekday is one when `cal` has a
    session on it, when `cal` does not cover it, or when it falls after `cal`'s last session row (rows that stop early
    are not a run of holidays): fail toward a page. A weekday holiday inside the rows (12-25) is not."""
    if day.weekday() >= 5:
        return False
    try:
        if cal.session_for(day) is not None:
            return True
    except CalendarError:
        return True
    last = last_session(cal)
    return last is None or day > last
