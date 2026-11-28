"""Pages to the owner. A page names a reason code and nothing else: no symbol, price or account number (#637).

`quantdesk_core.alerts.Pager` satisfies `Pages`; its text goes through the core scrubber before it is sent.
"""

from __future__ import annotations

from typing import Final, Protocol

from quantdesk_core.sanitise import code

SERVICE_WORDS: Final = "market data"


class Pages(Protocol):
    def fire(self, key: str, title: str, message: str, priority: int = 4) -> None: ...

    def resolve(self, key: str, title: str, message: str) -> None: ...


def page(pages: Pages | None, key: str, reason: str, priority: int = 4, detail: str = "") -> None:
    """Page once per `key` while it keeps firing. `reason` is a code (`STREAM_406`); `detail` must be a fixed word."""
    if pages is None:
        return
    pages.fire(key, SERVICE_WORDS, f"{code(reason)} {detail}".strip(), priority)


def recovered(pages: Pages | None, key: str, reason: str) -> None:
    if pages is None:
        return
    pages.resolve(key, SERVICE_WORDS, f"{code(reason)} recovered")
