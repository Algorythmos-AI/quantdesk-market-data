"""The recording window: when the tape and the P2 checks expect market data on a given New York date.

With a validated broker calendar the window comes from that calendar (extended hours around the session). Without
one (calendar: degraded) it is a conservative fixed 04:00-20:00 New York window. The fixed window is a recording
and measuring aid only: it is applied to every date, weekends and holidays included (no weekday logic, so it is
not a calendar), it is never handed to a data route, and it is never used while a real calendar is loaded.
"""

from __future__ import annotations

import datetime as dt
from dataclasses import dataclass
from typing import Final, Literal

from quantdesk_core.clock import Calendar, CalendarError, et

FIXED_OPEN: Final = "04:00"
FIXED_CLOSE: Final = "20:00"
PRE_OPEN: Final = dt.timedelta(hours=5, minutes=30)  # 04:00 for a 09:30 open
POST_CLOSE: Final = dt.timedelta(hours=4)  # 20:00 for a 16:00 close, 17:00 for a 13:00 early close


@dataclass(frozen=True)
class Window:
    day: dt.date
    start: dt.datetime
    end: dt.datetime
    source: Literal["calendar", "fixed"]

    @property
    def minutes(self) -> int:
        return int((self.end - self.start).total_seconds() // 60)

    def contains(self, t: dt.datetime) -> bool:
        return self.start <= t < self.end


def fixed_window(day: dt.date) -> Window:
    return Window(day, et(day, FIXED_OPEN), et(day, FIXED_CLOSE), "fixed")


def recording_window(day: dt.date, calendar: Calendar | None) -> Window | None:
    """The window for `day`. None when a real calendar says the market is closed (or does not cover the day: nothing
    is guessed). The fixed window is returned only when there is no calendar at all."""
    if calendar is None:
        return fixed_window(day)
    try:
        s = calendar.session_for(day)
    except CalendarError:
        return None
    return None if s is None else Window(day, s.open - PRE_OPEN, s.close + POST_CLOSE, "calendar")
