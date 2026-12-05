"""A small durable per-day record of what the P2 checks count: heartbeat results with stream states, REST 429s and
entitlement probes. JSON lines under `<data>/p2/<New York date>.jsonl`, codes and numbers only (no symbol, price or
account). Written by the service, read by `p2-report`, which runs in another process. A write that fails is ignored:
the ledger must never touch the data path."""

from __future__ import annotations

import datetime as dt
import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

from quantdesk_core.clock import ET


class Ledger:
    def __init__(self, root: Path, now: Callable[[], dt.datetime] = lambda: dt.datetime.now(dt.UTC)) -> None:
        self.root, self._now = root, now

    def path(self, day: dt.date) -> Path:
        return self.root / f"{day.isoformat()}.jsonl"

    def add(self, kind: str, **fields: Any) -> None:
        t = self._now()
        row = {"ts": t.isoformat(), "k": kind, **fields}
        try:
            self.root.mkdir(parents=True, exist_ok=True)
            with self.path(t.astimezone(ET).date()).open("a", encoding="utf-8") as f:
                f.write(json.dumps(row, separators=(",", ":")) + "\n")
        except OSError:
            pass


def read(root: Path, day: dt.date) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    try:
        for line in (root / f"{day.isoformat()}.jsonl").read_text(encoding="utf-8").splitlines():
            try:
                d = json.loads(line)
            except ValueError:
                continue
            if isinstance(d, dict):
                out.append(d)
    except OSError:
        pass
    return out
