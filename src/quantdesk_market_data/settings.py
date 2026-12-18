"""Non-secret settings, from the environment (`QD_MD_*`). Secrets are never read here: they are files under
/run/secrets (`DataSecrets`, `R2Secrets`, the core alert and healthcheck secrets)."""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

from quantdesk_market_data import API_KEY_ID
from quantdesk_market_data.budget import DEFAULT_PER_MINUTE, FLOOR_PER_MINUTE
from quantdesk_market_data.occ import is_stock_symbol

# The ten most liquid option underlyings (stocks and ETFs; an index root has no SIP quote).
DEFAULT_P2_SYMBOLS: tuple[str, ...] = ("SPY", "QQQ", "IWM", "TSLA", "NVDA", "AAPL", "AMD", "AMZN", "META", "MSFT")
DEFAULT_TAPE_RETENTION_DAYS = "7"  # local tape kept a week: about five sessions, the disk fills in about ten
MAX_P2_QUOTES = 900  # roots * contracts per root stays under the OPRA quote cap (950 kept by the client)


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
    # The prune's retention as written (default 7 days, which the 22:30 tape-prune job runs with when the variable is
    # not set; set but empty is malformed and refused), or None. Not parsed here: only the prune command reads it (`prune.retention_days`), so a wrong value
    # refuses that command (it never falls back to the default) and never stops the service.
    tape_retention_days: str | None = DEFAULT_TAPE_RETENTION_DAYS
    # Before deleting, the prune asks the bucket (a listing of the session's prefix) that each file is there with the receipt's size
    # and checksum. On unless QD_MD_TAPE_PRUNE_REMOTE_CHECK is exactly "0".
    tape_prune_remote_check: bool = True
    entitlement_recheck_s: float = 600.0
    p2_symbols: tuple[str, ...] = DEFAULT_P2_SYMBOLS
    p2_contracts_per_root: int = 40
    self_url: str = "http://market-data:8081"  # where the liveness job reaches the service (not 127.0.0.1)
    # Tape encoder processes (`tape.TapeRecorder`): 2 assumes the container's 2.5 CPU cap; 1 suits a 1.5 cap. 1 to 4,
    # anything else refused at start.
    tape_encoders: int = 2

    @property
    def tape_root(self) -> Path:
        return self.data_dir / "tape"

    @property
    def p2_root(self) -> Path:
        return self.data_dir / "p2"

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
        syms = tuple(x.strip().upper() for x in e.get("QD_MD_P2_SYMBOLS", "").split(",") if x.strip())
        syms = syms or DEFAULT_P2_SYMBOLS
        per_root = int(e.get("QD_MD_P2_CONTRACTS_PER_ROOT", "40"))
        if len(set(syms)) != len(syms) or not all(is_stock_symbol(x) for x in syms) or per_root < 1:
            raise ValueError("QD_MD_P2_SYMBOLS must be distinct stock symbols")
        raw_enc = e.get("QD_MD_TAPE_ENCODERS", "2")
        if not raw_enc.isdigit() or not 1 <= int(raw_enc) <= 4:
            raise ValueError("QD_MD_TAPE_ENCODERS must be a whole number from 1 to 4")
        if len(syms) * per_root > MAX_P2_QUOTES:
            raise ValueError("QD_MD_P2_SYMBOLS times QD_MD_P2_CONTRACTS_PER_ROOT is over the OPRA quote cap")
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
            # unset is the default; set (even empty) is the owner's value, and an empty one is refused by the prune
            tape_retention_days=e.get("QD_MD_TAPE_RETENTION_DAYS", DEFAULT_TAPE_RETENTION_DAYS),
            tape_prune_remote_check=e.get("QD_MD_TAPE_PRUNE_REMOTE_CHECK") != "0",
            entitlement_recheck_s=float(e.get("QD_MD_ENTITLEMENT_RECHECK_S", "600")),
            p2_symbols=syms,
            p2_contracts_per_root=per_root,
            self_url=e.get("QD_MD_SELF_URL", "http://market-data:8081").rstrip("/"),
            tape_encoders=int(raw_enc),
        )
