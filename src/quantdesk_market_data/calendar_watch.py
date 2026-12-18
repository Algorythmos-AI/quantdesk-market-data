"""Pages for a held calendar that has gone stale or no longer covers the days ahead (#46).

The calendar is never dropped for being old (no fallback replaces it, and quotes keep flowing), so the owner is told
instead, on transitions only (core's `fire` re-pages every 30 minutes while it keeps being called):

  * priority 4 once, when the held calendar goes CALENDAR_STALE or CALENDAR_NOT_COVERED;
  * priority 5 once per New York day, at the first check from 09:00 (until 16:00), when it is still bad and today is a
    session day in the held calendar. A day the calendar does not cover counts as a session day (fail toward a page);
    a closed day it does cover (a weekend, 12-25) does not page;
  * a recovery for every key fired, on the New York date it was fired on, once the calendar is sound again.

With no calendar held at all nothing here pages: that is the `calendar: degraded` state, which serves no data and is
reported as such in /health; a deployment with no calendar source would otherwise page every morning.
"""

from __future__ import annotations

import datetime as dt
import logging
from collections.abc import Callable
from typing import Final

from quantdesk_core.clock import ET

from quantdesk_market_data.calendar_source import CalendarStore
from quantdesk_market_data.pages import Pages, page, recovered

STALE_KEY: Final = "md-calendar"
MORNING_KEY: Final = "md-calendar-0900"
MORNING_FROM: Final = dt.time(9, 0)
MORNING_UNTIL: Final = dt.time(16, 0)
TICK_S: Final = 30.0

log = logging.getLogger("qd")


class CalendarWatch:
    def __init__(self, store: CalendarStore, pages: Pages | None, now: Callable[[], dt.datetime]) -> None:
        self.store, self._pages, self._now = store, pages, now
        self.firing: str | None = None  # the code paged at priority 4, until the calendar is sound again
        self._fired: list[tuple[str, dt.date]] = []  # (key, New York date) of every page sent for this incident
        self._morning_checked: dt.date | None = None

    def tick(self) -> None:
        if self.store.calendar is None:
            return
        now = self._now()
        ny = now.astimezone(ET)
        day = ny.date()
        codes = self.store.problems(now)
        if codes and self.firing is None:
            self.firing = codes[0]
            self._fired.append((STALE_KEY, day))
            log.warning("calendar not sound", extra={"code": codes[0]})
            page(self._pages, STALE_KEY, codes[0], 4)
        if self._morning_checked != day and MORNING_FROM <= ny.time() < MORNING_UNTIL:
            self._morning_checked = day
            if codes and self.store.is_session_day(day):
                self._fired.append((MORNING_KEY, day))
                page(self._pages, MORNING_KEY, codes[0], 5)
        if not codes and self.firing is not None:
            reason, fired = self.firing, self._fired
            self.firing, self._fired = None, []
            log.info("calendar sound again", extra={"code": reason})
            for key, d in fired:
                recovered(self._pages, key, reason, day=d)
