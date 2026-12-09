"""Dead-man pings to healthchecks.io for the jobs and the liveness check, through core's `HealthChecks`.

Slugs: `qd-market-data-live` (the liveness job, every 5 minutes), `qd-market-data-probe`, `qd-market-data-archive`
and `qd-market-data-prune`.
The key is the secret file `qd_hc_ping_key`; the proxy is `QD_PROXY_URL`. A ping never raises and never changes an
exit code; a missing key means no pings (logged once), not a failed job."""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Final

import httpx
from quantdesk_core.errors import FailClosedError
from quantdesk_core.hc import HcSecrets, HealthChecks

log = logging.getLogger("qd")
LIVE: Final = "qd-market-data-live"
PROBE: Final = "qd-market-data-probe"
ARCHIVE: Final = "qd-market-data-archive"
PRUNE: Final = "qd-market-data-prune"  # the deleting prune (the 20:30 tape-prune job); a listing by hand never pings
HOST_ID: Final = "market-data"


def make(secrets_dir: Path, proxy: str | None, transport: httpx.BaseTransport | None = None) -> HealthChecks | None:
    try:
        return HealthChecks(HcSecrets.load(secrets_dir).qd_hc_ping_key, HOST_ID, transport=transport, proxy=proxy)
    except (FailClosedError, ValueError):
        log.warning("no healthchecks pings: qd_hc_ping_key or QD_PROXY_URL is unusable")
        return None


def report(hc: HealthChecks | None, slug: str, exit_code: int) -> bool:
    """Success ping for exit 0, otherwise `/fail` with the exit code as the only body."""
    if hc is None:
        return False
    return hc.ping(slug, "" if exit_code == 0 else "fail", f"exit {exit_code}")
