"""Pages to the owner. A page names a reason code and nothing else: no symbol, price or account number (#637).

`quantdesk_core.alerts.Alerts` (and its `Pager`) satisfy `Pages`; their text goes through the core scrubber before it
is sent. Core's `fire(key)` sends only when the key is not already firing, and that state is kept on disk, so a key
that is never resolved silences every later incident. Two rules follow:

  * `DatedPages` puts the New York date on every key, so a new day always pages again, whatever happened before;
  * every code that clears by itself (a stream that comes back, a request that succeeds, a job that passes) calls
    `recovered` with the same key, and a repeating incident (a 429) uses a key of its own each time.

The service and every job share one alerts root (`/data/alerts`). Each builds its `Alerts` with an owner role (core
0.3.1): the service `SERVICE_ROLE`, every job `JOBS_ROLE`. The process that raised a priority-5 page then claims its own
60 s marker first, so the service's gate closes on the service's own lost page; any other process claims it only after
core's grace (120 s after it was raised) and leaves a tombstone, so the raising process still learns. One process on
the root without an owner would claim every marker at 60 s, as core 0.3.0 did, and the service could miss its own loss.
A job ends with `finish_job`: its pager is closed, and a priority-5 page it lost (or leaves unsent) makes it exit 1.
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
SERVICE_ROLE: Final = "md-service"  # the owner of the service's alerts (core 0.3.1 `Alerts(owner=...)`)
JOBS_ROLE: Final = "md-jobs"  # the owner of every job's alerts: probe, archive, prune
JOB_PAGES_WAIT_S: Final = 15.0  # a job's last pages: at most this long to deliver them before it exits
JOB_PAGE_LOST_RC: Final = 1  # a job that otherwise passed exits failed, so the host's OnFailure alert pages the owner


class Pages(Protocol):
    def fire(self, key: str, title: str, message: str, priority: int = 4) -> object: ...

    def resolve(self, key: str, title: str, message: str) -> object: ...


class DatedPages:
    """Adds the New York date to every key before it reaches core's Alerts or Pager.

    Core's `Pager` raises `PageLostError` (from `fire`, `resolve`, `check` or `close`) when a priority-5 page was lost:
    refused or unspoolable on every channel, or sent on no channel within 60 s of being raised, spooled or not (core
    0.3.0), or (core 0.3.1, with an owner) still unsent when a job's pager closes. The service must stay up but serve
    nothing while the owner cannot be told, so the error is never allowed to travel: it is caught here, logged (a fixed
    word, no text), counted in `lost`, and `on_lost` is called (the service sets it to close the entitlement gate)."""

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

    def close(self, timeout_s: float = JOB_PAGES_WAIT_S) -> bool:
        """A job's last call: deliver what the pager still holds (at most `timeout_s`), then say whether a priority-5
        page was lost in this process's life, at the close included (with an owner, core counts this process's own
        priority-5 pages that are still unsent). Never raises: `PageLostError` is a `FailClosedError`, which a job's
        caller would read as a refusal."""
        close = getattr(self._inner, "close", None)
        if close is not None:
            try:
                close(timeout_s)
            except PageLostError:
                self._lost()
            except Exception as e:  # noqa: BLE001 — a pager that cannot close cannot prove its pages went out
                log.error("pager close failed", extra={"exc": e.__class__.__name__})
                self._lost()
        return self.lost > 0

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


def finish_job(pages: Pages | None, rc: int) -> int:
    """A job's exit code once its pages are closed. A job that would exit 0 exits `JOB_PAGE_LOST_RC` when a priority-5
    page was lost (the host's `OnFailure` alert then pages the owner); a failed or refused job keeps its own code. No
    pager (no Telegram secrets): nothing to close, the code is kept. Logged with a fixed word, no page text."""
    if not isinstance(pages, DatedPages):
        return rc
    if not pages.close():
        return rc
    log.error("job page lost", extra={"code": "JOB_PAGE_LOST", "lost": pages.lost, "rc": rc})
    return JOB_PAGE_LOST_RC if rc == 0 else rc
