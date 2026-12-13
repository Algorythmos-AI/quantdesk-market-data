"""A small durable per-day record of what the P2 checks count: heartbeat results with stream states, REST 429s and
entitlement probes. JSON lines under `<data>/p2/<New York date>.jsonl`, codes and numbers only (no symbol, price or
account). Written by the service, read by `p2-report`, which runs in another process. A write that fails is ignored:
the ledger must never touch the data path. In the service (`background=True`) rows are written in order on one thread
of their own: `add` is called on the asyncio loop at every heartbeat and 429, and the file sits on the volume the tape
writer fsyncs, so a slow disk must delay the record, never the loop. A full queue drops the row and counts it."""

from __future__ import annotations

import datetime as dt
import json
import queue
import threading
from collections.abc import Callable
from pathlib import Path
from typing import Any

from quantdesk_core.clock import ET


class Ledger:
    def __init__(
        self,
        root: Path,
        now: Callable[[], dt.datetime] = lambda: dt.datetime.now(dt.UTC),
        *,
        background: bool = False,
        max_queue: int = 10_000,
    ) -> None:
        self.root, self._now = root, now
        self.dropped = 0
        self._q: queue.Queue[tuple[dt.date, str] | None] | None = None
        self._thread: threading.Thread | None = None
        if background:
            self._q = queue.Queue(maxsize=max_queue)
            self._thread = threading.Thread(target=self._run, name="p2-ledger", daemon=True)
            self._thread.start()

    def path(self, day: dt.date) -> Path:
        return self.root / f"{day.isoformat()}.jsonl"

    def add(self, kind: str, **fields: Any) -> None:
        t = self._now()
        row = {"ts": t.isoformat(), "k": kind, **fields}
        day, line = t.astimezone(ET).date(), json.dumps(row, separators=(",", ":")) + "\n"
        if self._q is None:
            self._write(day, line)
            return
        try:
            self._q.put_nowait((day, line))
        except queue.Full:
            self.dropped += 1

    def _write(self, day: dt.date, line: str) -> None:
        try:
            self.root.mkdir(parents=True, exist_ok=True)
            with self.path(day).open("a", encoding="utf-8") as f:
                f.write(line)
        except OSError:
            pass

    def _run(self) -> None:
        assert self._q is not None
        while (item := self._q.get()) is not None:
            self._write(*item)

    def close(self, timeout_s: float = 5.0) -> None:
        """Write what is queued, then stop the writer (shutdown). Waits at most `timeout_s`."""
        if self._q is None or self._thread is None:
            return
        try:
            self._q.put(None, timeout=timeout_s)
        except queue.Full:
            return
        self._thread.join(timeout_s)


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
