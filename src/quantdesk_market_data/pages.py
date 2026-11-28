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
from collections.abc import Callable
from typing import Final, Protocol

from quantdesk_core.clock import ET
from quantdesk_core.sanitise import code

SERVICE_WORDS: Final = "market data"


class Pages(Protocol):
    def fire(self, key: str, title: str, message: str, priority: int = 4) -> object: ...

    def resolve(self, key: str, title: str, message: str) -> object: ...


class DatedPages:
    """Adds the New York date to every key before it reaches core's Alerts or Pager."""

    def __init__(self, inner: Pages, today: Callable[[], dt.date] = lambda: dt.datetime.now(ET).date()) -> None:
        self._inner, self._today = inner, today

    def _key(self, key: str) -> str:
        return f"{key}:{self._today().isoformat()}"

    def fire(self, key: str, title: str, message: str, priority: int = 4) -> object:
        return self._inner.fire(self._key(key), title, message, priority)

    def resolve(self, key: str, title: str, message: str) -> object:
        return self._inner.resolve(self._key(key), title, message)


def page(pages: Pages | None, key: str, reason: str, priority: int = 4, detail: str = "") -> None:
    """Page once per `key` while it keeps firing. `reason` is a code (`STREAM_406`); `detail` must be a fixed word."""
    if pages is None:
        return
    pages.fire(key, SERVICE_WORDS, f"{code(reason)} {detail}".strip(), priority)


def recovered(pages: Pages | None, key: str, reason: str) -> None:
    if pages is None:
        return
    pages.resolve(key, SERVICE_WORDS, f"{code(reason)} recovered")
