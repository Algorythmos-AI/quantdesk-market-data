"""Pages for a held calendar that has gone stale or no longer covers the days ahead (#46).

The calendar is never dropped for being old (no fallback replaces it, and quotes keep flowing), so the owner is told
instead, on transitions only (core's `fire` re-pages every 30 minutes while it keeps being called):

  * priority 4 once when the held calendar goes CALENDAR_STALE, and once more if it gets worse (CALENDAR_NOT_COVERED);
  * the morning page, once per New York day, at the first check from 09:00 to 16:00 while it is still bad and today is
    a session day (`calendar_source.is_session_day`: a weekend never is; an uncovered weekday, or one after the last
    session row, is; a weekday holiday in the rows, such as 12-25, is not). It is priority 5 only from 09:00 to 09:30,
    before the open; any later (a restart at 11:00, say) it is priority 4. A lost priority-5 page closes the
    entitlement gate (`DatedPages.on_lost`), so it must never be sent while a session is trading;
  * a recovery, once the calendar is sound again, for every key fired and for each calendar key of today and the two
    days before (a no-op in core for a key that is not firing).

What has been sent is kept on disk (`calendar-pages.json` beside the calendar cache), so a restart neither pages
again nor forgets what to resolve. A state file that cannot be read or written is treated as empty: page rather than
stay silent.

With no calendar held at all nothing here pages: that is the `calendar: degraded` state, which serves no data and is
reported as such in /health; a deployment with no calendar source would otherwise page every morning.
"""

from __future__ import annotations

import datetime as dt
import json
import logging
from collections.abc import Callable
from pathlib import Path
from typing import Any, Final

from quantdesk_core.clock import ET

from quantdesk_market_data.calendar_source import CalendarStore, is_session_day
from quantdesk_market_data.pages import Pages, page, recovered

KEYS: Final = {"CALENDAR_STALE": "md-calendar-stale", "CALENDAR_NOT_COVERED": "md-calendar-uncovered"}
RANK: Final = {"CALENDAR_STALE": 1, "CALENDAR_NOT_COVERED": 2}
MORNING_KEY: Final = "md-calendar-0900"
MORNING_FROM: Final = dt.time(9, 0)
URGENT_UNTIL: Final = dt.time(9, 30)  # priority 5 only before the open
MORNING_UNTIL: Final = dt.time(16, 0)
RESOLVE_BACK_DAYS: Final = 2
TICK_S: Final = 30.0

log = logging.getLogger("qd")


class CalendarWatch:
    def __init__(
        self, store: CalendarStore, pages: Pages | None, now: Callable[[], dt.datetime], state_path: Path
    ) -> None:
        self.store, self._pages, self._now, self._path = store, pages, now, state_path
        doc = self._read()
        firing = doc.get("firing")
        self.firing: str | None = firing if firing in RANK else None  # the worst code paged in this incident
        self._fired: list[tuple[str, dt.date]] = []  # (key, New York date) of every page sent for this incident
        for x in doc.get("fired") or []:
            try:
                self._fired.append((str(x[0]), dt.date.fromisoformat(str(x[1]))))
            except (TypeError, ValueError, IndexError):
                continue
        try:
            self._morning_checked: dt.date | None = dt.date.fromisoformat(str(doc["morning"]))
        except (KeyError, TypeError, ValueError):
            self._morning_checked = None

    def _read(self) -> dict[str, Any]:
        try:
            doc = json.loads(self._path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return {}
        return doc if isinstance(doc, dict) else {}

    def _save(self) -> None:
        doc = {
            "firing": self.firing,
            "fired": [[k, d.isoformat()] for k, d in self._fired],
            "morning": self._morning_checked.isoformat() if self._morning_checked else None,
        }
        try:
            self._path.parent.mkdir(parents=True, exist_ok=True)
            tmp = self._path.with_suffix(".tmp")
            tmp.write_text(json.dumps(doc), encoding="utf-8")
            tmp.replace(self._path)
        except OSError:
            pass  # held in memory: the worst case is one page again after a restart

    def tick(self) -> None:
        cal = self.store.calendar
        if cal is None:
            return
        now = self._now()
        ny = now.astimezone(ET)
        day = ny.date()
        codes = self.store.problems(now)
        changed = paged_now = False
        if codes and (self.firing is None or RANK[codes[0]] > RANK[self.firing]):
            self.firing = codes[0]
            self._fired.append((KEYS[codes[0]], day))
            log.warning("calendar not sound", extra={"code": codes[0]})
            page(self._pages, KEYS[codes[0]], codes[0], 4)
            changed = paged_now = True
        if self._morning_checked != day and MORNING_FROM <= ny.time() < MORNING_UNTIL:
            self._morning_checked, changed = day, True
            if codes and is_session_day(cal, day):
                urgent = ny.time() < URGENT_UNTIL
                if urgent or not paged_now:  # a priority-4 page this very tick already says it
                    self._fired.append((MORNING_KEY, day))
                    page(self._pages, MORNING_KEY, codes[0], 5 if urgent else 4)
        if not codes and self.firing is not None:
            reason, fired = self.firing, self._fired
            self.firing, self._fired, changed = None, [], True
            log.info("calendar sound again", extra={"code": reason})
            keys = list(dict.fromkeys(fired))
            for back in range(RESOLVE_BACK_DAYS + 1):
                d = day - dt.timedelta(days=back)
                keys += [(k, d) for k in (*KEYS.values(), MORNING_KEY) if (k, d) not in keys]
            for key, d in keys:
                recovered(self._pages, key, reason, day=d)
        if changed:
            self._save()
