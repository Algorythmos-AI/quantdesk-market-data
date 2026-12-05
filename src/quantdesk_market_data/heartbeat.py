"""The health heartbeat: every 60 s the `quantdesk/health@1` document goes to `QD_API_URL/ingest/health`, signed with
core's header scheme (key `qd_publish_key`, key id `market-data-1`). The api shows a service as down when it stops.

Core's `Publisher` takes https URLs only and the api is `http://api:8000` on qd-internal, so this signs with core's
`signed_headers` (the same headers `Publisher` sends) over an httpx client of its own: no environment, no redirects.
http is allowed only for a single internal service label (core's `internal_label`). Every failure is logged as a fixed
code and never raised: the api being down must not touch the data path. A 409 (the api holds a newer document) counts
as delivered. Each send uses its own second, because the api treats an identical POST in the same second as a replay.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from collections.abc import Callable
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
        on_result: Callable[[bool, str], None] | None = None,
    ) -> None:
        self.on_result = on_result
        if not KEY_ID_RE.fullmatch(key_id):
            raise ValueError("bad key id")
        self.url = check_api_url(api_url) + "/ingest/health"
        self.key_id, self._key, self._clock = key_id, key, clock
        self._client = client or httpx.AsyncClient(timeout=TIMEOUT_S, follow_redirects=False, trust_env=False)
        self._last_ts = 0
        self.sent = 0
        self.last_code = "none"

    async def aclose(self) -> None:
        await self._client.aclose()

    async def send(self, doc: dict[str, Any]) -> bool:
        """POST one health document. True when delivered; False (with `last_code`) otherwise. Never raises."""
        ok = await self._send(doc)
        if self.on_result is not None:
            with contextlib.suppress(Exception):  # a counter must never reach the data path
                self.on_result(ok, self.last_code)
        return ok

    async def _send(self, doc: dict[str, Any]) -> bool:
        try:
            body = canonical_json(doc).encode()
            ts = max(int(self._clock()), self._last_ts + 1)
            self._last_ts = ts
            r = await self._client.post(
                self.url, content=body, headers=signed_headers(body, self.key_id, self._key, ts)
            )
            self.last_code = f"http_{r.status_code}"
        except httpx.HTTPError as e:
            self.last_code = f"network_{e.__class__.__name__}"[:48]
        except Exception as e:  # noqa: BLE001 — nothing here may reach the data path
            self.last_code = f"error_{e.__class__.__name__}"[:48]
        else:
            if r.status_code in (200, 409):
                self.sent += 1
                return True
        log.warning("health heartbeat not delivered", extra={"code": self.last_code})
        return False

    async def run(self, make_doc: Callable[[], dict[str, Any]], interval_s: float = INTERVAL_S) -> None:
        while True:
            try:
                await asyncio.wait_for(self.send(make_doc()), TIMEOUT_S * 3)
            except Exception as e:  # noqa: BLE001 — a bad document or a slow api: log, carry on
                log.warning("health heartbeat failed", extra={"exc": e.__class__.__name__})
            await asyncio.sleep(interval_s)
