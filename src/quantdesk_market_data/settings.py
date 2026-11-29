"""Non-secret settings, from the environment (`QD_MD_*`). Secrets are never read here: they are files under
/run/secrets (`DataSecrets`, `R2Secrets`, the core alert and healthcheck secrets)."""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

from quantdesk_market_data import API_KEY_ID
from quantdesk_market_data.budget import DEFAULT_PER_MINUTE, FLOOR_PER_MINUTE


@dataclass(frozen=True)
class Settings:
    data_dir: Path = Path("/data")
    host: str = "0.0.0.0"  # noqa: S104 — inside the container's own networks; nothing is published on the host
    port: int = 8081
    budget_per_min: int = DEFAULT_PER_MINUTE
    calendar_url: str | None = None
    contracts_url: str | None = None
    assets_url: str | None = None
    api_url: str = "http://api:8000"
    api_key_id: str = API_KEY_ID
    proxy_url: str | None = None  # core's alert client ignores HTTPS_PROXY: it takes this one explicitly
    calendar_internal_hosts: tuple[str, ...] = ("execution",)
    tape_bucket: str | None = None
    entitlement_recheck_s: float = 600.0

    @property
    def tape_root(self) -> Path:
        return self.data_dir / "tape"

    @property
    def assets_root(self) -> Path:
        return self.data_dir / "assets"

    @property
    def arrivals_root(self) -> Path:
        return self.data_dir / "arrivals"

    @property
    def alerts_root(self) -> Path:
        return self.data_dir / "alerts"

    @property
    def calendar_cache(self) -> Path:
        return self.data_dir / "calendar.json"

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> Settings:
        e = os.environ if env is None else env
        budget = int(e.get("QD_MD_BUDGET_PER_MIN", DEFAULT_PER_MINUTE))
        if not FLOOR_PER_MINUTE <= budget <= 10_000:
            raise ValueError("QD_MD_BUDGET_PER_MIN must be between the floor and the login's limit")
        return cls(
            data_dir=Path(e.get("QD_MD_DATA_DIR", "/data")),
            host=e.get("QD_MD_HOST", "0.0.0.0"),  # noqa: S104
            port=int(e.get("QD_MD_PORT", "8081")),
            budget_per_min=budget,
            calendar_url=e.get("QD_MD_CALENDAR_URL") or None,
            contracts_url=e.get("QD_MD_CONTRACTS_URL") or None,
            assets_url=e.get("QD_MD_ASSETS_URL") or None,
            api_url=e.get("QD_API_URL", "http://api:8000"),
            api_key_id=e.get("QD_API_KEY_ID", API_KEY_ID),
            proxy_url=e.get("QD_PROXY_URL") or None,
            calendar_internal_hosts=tuple(
                h for h in e.get("QD_MD_CALENDAR_INTERNAL_HOSTS", "execution").split(",") if h
            ),
            tape_bucket=e.get("QD_MD_TAPE_BUCKET") or None,
            entitlement_recheck_s=float(e.get("QD_MD_ENTITLEMENT_RECHECK_S", "600")),
        )
