"""The health heartbeat: every 60 s the `quantdesk/health@1` document goes to `QD_API_URL/ingest/health`, signed with
core's header scheme (key `qd_publish_key`, key id `market-data-1`). The api shows a service as down when it stops.

Core's `Publisher` takes https URLs only and the api is `http://api:8000` on qd-internal, so this signs with core's
`signed_headers` (the same headers `Publisher` sends) over an httpx client of its own: no environment, no redirects.
http is allowed only for a single internal service label (core's `internal_label`). Every failure is logged as a fixed
code and never raised: the api being down must not touch the data path. A 409 (the api holds a newer document) counts
as delivered. Each send uses its own second, because the api treats an identical POST in the same second as a replay.

Ticks are on the minute boundary: tick n is due at `start + n * INTERVAL_S` on the monotonic clock, whatever the
previous send took, so a slow or failed send never drifts the later minutes (P2 defect 4). Each send runs in a task of
its own, cut off at `SEND_DEADLINE_S`, and every tick ends in exactly one `on_result` call: a send cut off by the
deadline is reported as `timeout_SendDeadline`, never silently missing. A boundary that has passed by a whole interval
(the loop was stalled) is counted in `missed` and skipped, never sent late in a burst.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from collections.abc import Awaitable, Callable
from typing import Any, Final
from urllib.parse import urlsplit

import httpx
from pydantic import SecretStr
from quantdesk_core.config import internal_label
from quantdesk_core.ids import canonical_json
from quantdesk_core.publish import KEY_ID_RE, signed_headers

from quantdesk_market_data import API_KEY_ID  # noqa: F401 (the default key id lives next to the service name)

log = logging.getLogger("qd")
INTERVAL_S: Final = 60.0
TIMEOUT_S: Final = 3.0
SEND_DEADLINE_S: Final = TIMEOUT_S * 3
DEADLINE_CODE: Final = "timeout_SendDeadline"


def check_api_url(url: str) -> str:
    """https anywhere, or http for one internal service label (`http://api:8000`); no userinfo, query or fragment."""
    u = urlsplit(url)
    if u.username or u.password or u.query or u.fragment or not u.hostname:
        raise ValueError("a plain API origin")
    if u.scheme == "http":
        internal_label(u.hostname)
    elif u.scheme != "https":
        raise ValueError("http (internal) or https")
    return url.rstrip("/")


class HealthPublisher:
    def __init__(
        self,
        api_url: str,
        key_id: str,
        key: SecretStr,
        *,
        client: httpx.AsyncClient | None = None,
        clock: Callable[[], float] = time.time,
        monotonic: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        send_deadline_s: float = SEND_DEADLINE_S,
        on_result: Callable[[bool, str], None] | None = None,
    ) -> None:
        self.on_result = on_result
        if not KEY_ID_RE.fullmatch(key_id):
            raise ValueError("bad key id")
        self.url = check_api_url(api_url) + "/ingest/health"
        self.key_id, self._key, self._clock = key_id, key, clock
        self._monotonic, self._sleep, self._deadline = monotonic, sleep, send_deadline_s
        self._client = client or httpx.AsyncClient(timeout=TIMEOUT_S, follow_redirects=False, trust_env=False)
        self._last_ts = 0
        self._inflight: set[asyncio.Task[None]] = set()
        self.sent = 0
        self.ticks = 0
        self.missed = 0
        self.last_code = "none"

    async def aclose(self) -> None:
        await self._client.aclose()

    def _notify(self, ok: bool, code: str) -> None:
        if self.on_result is not None:
            with contextlib.suppress(Exception):  # a counter must never reach the data path
                self.on_result(ok, code)

    async def send(self, doc: dict[str, Any]) -> bool:
        """POST one health document. True when delivered; False (with `last_code`) otherwise. Never raises."""
        ok, code = await self._send(doc)
        self._notify(ok, code)
        return ok

    async def _send(self, doc: dict[str, Any]) -> tuple[bool, str]:
        """The code is returned as well as kept, so two sends in flight cannot misattribute `last_code`."""
        try:
            body = canonical_json(doc).encode()
            ts = max(int(self._clock()), self._last_ts + 1)
            self._last_ts = ts
            r = await self._client.post(
                self.url, content=body, headers=signed_headers(body, self.key_id, self._key, ts)
            )
            code = f"http_{r.status_code}"
        except httpx.HTTPError as e:
            code = f"network_{e.__class__.__name__}"[:48]
        except Exception as e:  # noqa: BLE001 — nothing here may reach the data path
            code = f"error_{e.__class__.__name__}"[:48]
        else:
            self.last_code = code
            if r.status_code in (200, 409):
                self.sent += 1
                return True, code
        self.last_code = code
        log.warning("health heartbeat not delivered", extra={"code": code})
        return False, code

    async def _tick(self, make_doc: Callable[[], dict[str, Any]]) -> None:
        """One tick: build the document, send it under the deadline, report exactly once."""
        try:
            doc = make_doc()
        except Exception as e:  # noqa: BLE001 — a bad document: log, the next tick tries again
            log.warning("health heartbeat failed", extra={"exc": e.__class__.__name__})
            return
        try:
            await asyncio.wait_for(self.send(doc), self._deadline)
        except TimeoutError:
            self.last_code = DEADLINE_CODE
            log.warning("health heartbeat not delivered", extra={"code": DEADLINE_CODE})
            self._notify(False, DEADLINE_CODE)
        except Exception as e:  # noqa: BLE001 — never reaches the data path
            log.warning("health heartbeat failed", extra={"exc": e.__class__.__name__})

    def _spawn(self, make_doc: Callable[[], dict[str, Any]]) -> None:
        self.ticks += 1
        t = asyncio.create_task(self._tick(make_doc), name="heartbeat-send")
        self._inflight.add(t)
        t.add_done_callback(self._inflight.discard)

    async def run(self, make_doc: Callable[[], dict[str, Any]], interval_s: float = INTERVAL_S) -> None:
        """Tick n at `start + n * interval_s`: the send runs in its own task, so its duration never moves a tick."""
        start = self._monotonic()
        n = 0
        try:
            while True:
                now, due = self._monotonic(), start + n * interval_s
                if interval_s > 0 and now - due >= interval_s:  # whole boundaries passed while the loop was stalled
                    k = int((now - due) // interval_s)
                    self.missed += k
                    n += k  # the stale boundaries are skipped, never sent late in a burst
                    log.warning("health heartbeat ticks missed", extra={"missed": k})
                self._spawn(make_doc)  # tick n, at its boundary (or as soon after as the loop allowed)
                n += 1
                await self._sleep(max(0.0, start + n * interval_s - self._monotonic()))
        finally:
            for t in list(self._inflight):
                t.cancel()
            for t in list(self._inflight):
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await t
