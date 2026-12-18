"""Pages to the owner. A page names a reason code and nothing else: no symbol, price or account number (#637).

`quantdesk_core.alerts.Alerts` (and its `Pager`) satisfy `Pages`; their text goes through the core scrubber before it
is sent. Core's `fire(key)` sends only when the key is not already firing, and that state is kept on disk, so a key
that is never resolved silences every later incident. Two rules follow:

  * `DatedPages` puts the New York date on every key, so a new day always pages again, whatever happened before;
  * every code that clears by itself (a stream that comes back, a request that succeeds, a job that passes) calls
    `recovered` with the same key, and a repeating incident (a 429) uses a key of its own each time.
"""

from __future__ import annotations

import datetime as dt
import logging
from collections.abc import Callable
from typing import Final, Protocol

from quantdesk_core.alerts import PageLostError
from quantdesk_core.clock import ET
from quantdesk_core.sanitise import code

log = logging.getLogger("qd")
SERVICE_WORDS: Final = "market data"


class Pages(Protocol):
    def fire(self, key: str, title: str, message: str, priority: int = 4) -> object: ...

    def resolve(self, key: str, title: str, message: str) -> object: ...


class DatedPages:
    """Adds the New York date to every key before it reaches core's Alerts or Pager.

    Core's `Pager` raises `PageLostError` (from `fire`, `resolve`, `check` or `close`) when a priority-5 page was lost:
    refused or unspoolable on every channel, or (core 0.3.0) sent on no channel within 60 s of being raised, spooled or
    not. The service must stay up but serve nothing while the owner cannot be told, so the error is never allowed to
    travel: it is caught here, logged (a fixed word, no text), counted in `lost`, and `on_lost` is called (the service
    sets it to close the entitlement gate)."""

    def __init__(
        self,
        inner: Pages,
        today: Callable[[], dt.date] = lambda: dt.datetime.now(ET).date(),
        on_lost: Callable[[], None] | None = None,
    ) -> None:
        self._inner, self._today, self.on_lost = inner, today, on_lost
        self.lost = 0

    def _lost(self) -> None:
        self.lost += 1
        log.error("a priority-5 page was lost: not sent on any channel")
        if self.on_lost is not None:
            self.on_lost()

    def check(self) -> None:
        """Surface a lost page found by the pager's thread since the last call (and run `on_lost`)."""
        check = getattr(self._inner, "check", None)
        if check is not None:
            try:
                check()
            except PageLostError:
                self._lost()

    def _key(self, key: str, day: dt.date | None = None) -> str:
        return f"{key}:{(day or self._today()).isoformat()}"

    def fire(self, key: str, title: str, message: str, priority: int = 4) -> object:
        try:
            return self._inner.fire(self._key(key), title, message, priority)
        except PageLostError:
            self._lost()
            return None

    def resolve(self, key: str, title: str, message: str, day: dt.date | None = None) -> object:
        """`day`: the New York date the key was fired on, when that may be an earlier day than today."""
        try:
            return self._inner.resolve(self._key(key, day), title, message)
        except PageLostError:
            self._lost()
            return None


def page(pages: Pages | None, key: str, reason: str, priority: int = 4, detail: str = "") -> None:
    """Page once per `key` while it keeps firing. `reason` is a code (`STREAM_406`); `detail` must be a fixed word."""
    if pages is None:
        return
    pages.fire(key, SERVICE_WORDS, f"{code(reason)} {detail}".strip(), priority)


def recovered(pages: Pages | None, key: str, reason: str, day: dt.date | None = None) -> None:
    """`day`: the New York date the page was fired on, so a recovery on a later day still reaches the dated key."""
    if pages is None:
        return
    if day is not None and isinstance(pages, DatedPages):
        pages.resolve(key, SERVICE_WORDS, f"{code(reason)} recovered", day=day)
        return
    pages.resolve(key, SERVICE_WORDS, f"{code(reason)} recovered")
