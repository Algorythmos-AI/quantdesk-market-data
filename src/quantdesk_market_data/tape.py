# Ported from trading-lab-research@96b66c09 src/wt/lab/{recorder,tape,manifest}.py (write-once parts, chained manifest written last, disk guard); changes: raw SIP and OPRA stream events as gzip JSONL, no focus list, tiers or sweeps.
"""The tape recorder: every raw stream event, as received, on local disk.

Layout: `<root>/<session>/<stream>-NNNN.jsonl.gz` plus, when the session is sealed, `manifest.json`. A session runs
from 17:00 New York to the next 17:00 (key = the New York date of the event time plus seven hours), so a weekday's
regular and extended hours land in one folder. Each line is `{"recv_ns": <host clock>, "stream": "sip"|"opra",
"ev": <the event exactly as Alpaca sent it>}`; stream gaps are lines with `"ev": {"T": "gap", ...}`.

Rules: a part is a complete gzip file written to a temporary name, fsynced, then renamed, so a crash loses at most
the unflushed buffer; a part is never rewritten, and a restart continues at the next free number; the manifest lists
every part with its sha256 and row count and the previous manifest's sha256 (a chain), and is written last,
atomically; an event for a sealed session is dropped and counted (nothing already sealed changes); recording stops,
with a page, when the disk has less than the configured free space.

Writing is off the caller's thread once `start_writer()` is called (the service does; the archive job does not): a
full buffer wakes one dedicated writer thread, which flushes everything buffered. Rows keep their order within a feed
because every flush takes the whole buffer under the lock and the flushes themselves are serialised by `_io_lock`. The
part number is cached per session and stream after one directory listing, re-listed only if the cached name exists.
Backpressure is bounded and explicit: with `MAX_PENDING_PARTS` parts' worth of rows waiting, a full buffer is flushed on
the caller's thread as it was before the writer existed, and `inline_flushes` counts it. No row is ever dropped here.
"""

from __future__ import annotations

import datetime as dt
import gzip
import hashlib
import json
import logging
import os
import shutil
import threading
from collections.abc import Callable
from pathlib import Path
from typing import Any, Final

from quantdesk_core.clock import ET, et, require_aware

from quantdesk_market_data.pages import Pages, page
from quantdesk_market_data.window import fixed_window

log = logging.getLogger("qd")
MANIFEST: Final = "manifest.json"
HEAD: Final = "chain-head.json"
DEGRADED_MARK: Final = "calendar-degraded.json"  # written beside the parts while no real calendar is loaded
SESSION_ROLL_HHMM: Final = "17:00"
MIN_FREE_BYTES: Final = 2 * 1024**3
FLUSH_ROWS: Final = 5000
MAX_PENDING_PARTS: Final = 40  # the writer's high-water mark, in parts of FLUSH_ROWS; beyond it the caller flushes


def session_key(ts: dt.datetime) -> str:
    """The session an event belongs to: the New York date of (time + 7 h), so 17:00 ET starts the next session."""
    return (require_aware(ts).astimezone(ET) + dt.timedelta(hours=7)).date().isoformat()


def session_end(session: str) -> dt.datetime:
    """When a session closes: 17:00 New York on its date (UTC)."""
    return et(dt.date.fromisoformat(session), SESSION_ROLL_HHMM).astimezone(dt.UTC)


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def atomic_write(path: Path, data: bytes) -> None:
    tmp = path.with_name(path.name + ".tmp")
    with tmp.open("wb") as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())
    tmp.replace(path)


class TapeRecorder:
    def __init__(
        self,
        root: Path,
        *,
        pages: Pages | None = None,
        min_free_bytes: int = MIN_FREE_BYTES,
        flush_rows: int = FLUSH_ROWS,
        free_bytes: Callable[[Path], int] | None = None,
        calendar_degraded: Callable[[], bool] = lambda: False,
        max_pending_parts: int = MAX_PENDING_PARTS,
    ) -> None:
        self.root = root
        self._degraded = calendar_degraded
        self._pages = pages
        self._min_free = min_free_bytes
        self._flush_rows = flush_rows
        self._max_pending_rows = max(1, max_pending_parts) * flush_rows
        self._free = free_bytes or (lambda p: shutil.disk_usage(p).free)
        self._lock = threading.Lock()  # the buffers
        self._io_lock = threading.Lock()  # one flush at a time, so two never pick the same part number
        self._buf: dict[tuple[str, str], list[str]] = {}
        self._next: dict[tuple[str, str], int] = {}  # the next part number per (session, stream), after one listing
        self._writer: threading.Thread | None = None
        self._writer_stop = threading.Event()
        self._wake = threading.Event()  # a full buffer is waiting for the writer
        self._idle = threading.Event()  # the writer has written everything it was woken for
        self.stopped_for_disk = False
        self.late_dropped = 0
        self.rows_recorded = 0
        self.inline_flushes = 0  # full buffers flushed on the caller's thread because the writer was behind
        self.writer_flushes = 0
        self.writer_errors = 0  # flushes on the writer thread that raised something other than an OSError
        self.last_error: str | None = None

    # ---- the writer thread ----
    def start_writer(self) -> None:
        """Write full buffers on a thread of this recorder's own instead of the caller's. Idempotent."""
        if self._writer is not None:
            return
        self._writer_stop.clear()
        self._idle.clear()
        self._writer = threading.Thread(target=self._writer_loop, name="tape-writer", daemon=True)
        self._writer.start()

    def stop_writer(self) -> None:
        """Stop the writer and wait for it. Whatever is still buffered is the caller's to `flush()`."""
        w = self._writer
        if w is None:
            return
        self._writer_stop.set()
        self._wake.set()
        w.join()
        self._writer = None

    def wait_idle(self, timeout: float) -> bool:
        """True once the writer has written every buffer it was woken for (false if the writer is not running)."""
        return self._writer is not None and self._idle.wait(timeout)

    def _writer_loop(self) -> None:
        while not self._writer_stop.is_set():
            self._wake.wait()
            if self._writer_stop.is_set():
                return
            self._wake.clear()
            try:
                self.flush()  # an OSError is kept in last_error; anything else must not end the writer
            except Exception as e:  # noqa: BLE001 — the thread goes on, as the stream did when the caller flushed
                self.writer_errors += 1
                log.error("tape writer flush failed", extra={"exc": e.__class__.__name__})
            self.writer_flushes += 1
            if not self._wake.is_set():
                self._idle.set()

    def pending_rows(self) -> int:
        with self._lock:
            return sum(len(b) for b in self._buf.values())

    # ---- the sink the stream state calls ----
    def record(self, stream: str, events: list[dict[str, Any]], recv: dt.datetime) -> None:
        recv_ns = int(recv.timestamp() * 1_000_000_000)
        self._add(
            stream,
            recv,
            [
                json.dumps({"recv_ns": recv_ns, "stream": stream, "ev": e}, separators=(",", ":"), default=str)
                for e in events
            ],
        )

    def gap(self, stream: str, event: str, at: dt.datetime) -> None:
        recv_ns = int(at.timestamp() * 1_000_000_000)
        line = json.dumps(
            {"recv_ns": recv_ns, "stream": stream, "ev": {"T": "gap", "event": event}}, separators=(",", ":")
        )
        self._add(stream, at, [line])

    def _add(self, stream: str, at: dt.datetime, lines: list[str]) -> None:
        if self.stopped_for_disk or not lines:
            return
        key = session_key(at)
        if (self.root / key / MANIFEST).exists():
            self.late_dropped += len(lines)
            return
        with self._lock:
            buf = self._buf.setdefault((key, stream), [])
            buf.extend(lines)
            full = len(buf) >= self._flush_rows
            pending = sum(len(b) for b in self._buf.values()) if full else 0
            if full and self._writer is not None and pending < self._max_pending_rows:
                self._idle.clear()
                self._wake.set()
                return
        if not full:
            return
        if self._writer is not None:
            self.inline_flushes += 1  # the writer is behind by the high-water mark: the caller writes, as before
        self.flush()

    # ---- parts ----
    def _next_part(self, folder: Path, stream: str) -> int:
        nums = [
            int(p.name.split("-")[-1].split(".")[0])
            for p in folder.glob(f"{stream}-*.jsonl.gz")
            if p.name.split("-")[-1].split(".")[0].isdigit()
        ]
        return max(nums, default=0) + 1

    def _part_number(self, folder: Path, session: str, stream: str) -> int:
        """The cached next number; the folder is listed once per session and stream, or again if the name exists."""
        n = self._next.get((session, stream))
        if n is None or (folder / f"{stream}-{n:04d}.jsonl.gz").exists():
            n = self._next_part(folder, stream)
        return n

    def flush(self) -> int:
        """Write every buffer as a new part. Returns rows written. Never raises: a failure is kept in `last_error`."""
        with self._io_lock:
            return self._flush()

    def _flush(self) -> int:
        with self._lock:
            pending, self._buf = self._buf, {}
        written = 0
        for (session, stream), lines in sorted(pending.items()):
            if not lines:
                continue
            try:
                folder = self.root / session
                folder.mkdir(parents=True, exist_ok=True)
                self._mark_degraded(folder, session)
                if self._free(self.root) < self._min_free:
                    self.stopped_for_disk = True
                    page(self._pages, "md-tape-disk", "TAPE_DISK_LOW", 5)
                    return written
                n = self._part_number(folder, session, stream)
                body = gzip.compress(("\n".join(lines) + "\n").encode("utf-8"), compresslevel=6, mtime=0)
                atomic_write(folder / f"{stream}-{n:04d}.jsonl.gz", body)
                self._next[(session, stream)] = n + 1
                written += len(lines)
                self.rows_recorded += len(lines)
            except OSError as e:
                self.last_error = e.__class__.__name__
                page(self._pages, "md-tape-write", "TAPE_WRITE_FAILED", 5)
                with self._lock:  # keep the rows for the next flush
                    self._buf.setdefault((session, stream), [])[:0] = lines
        return written

    def _mark_degraded(self, folder: Path, session: str) -> None:
        """While no real calendar is loaded, every session folder written to is stamped on disk, so whoever seals it
        (this service or the archive job) puts `calendar: degraded` in the manifest."""
        mark = folder / DEGRADED_MARK
        if not self._degraded() or mark.exists():
            return
        w = fixed_window(dt.date.fromisoformat(session))
        doc = {
            "calendar": "degraded",
            "window": {
                "source": w.source,
                "start": w.start.astimezone(dt.UTC).isoformat(),
                "end": w.end.astimezone(dt.UTC).isoformat(),
            },
        }
        atomic_write(mark, (json.dumps(doc, sort_keys=True) + "\n").encode("utf-8"))

    # ---- sealing ----
    def previous_manifest_sha(self, session: str) -> str | None:
        head = self.root / HEAD
        best: tuple[str, str] | None = None
        try:
            h = json.loads(head.read_text(encoding="utf-8"))
            if isinstance(h, dict) and str(h.get("session", "")) < session and isinstance(h.get("sha256"), str):
                best = (str(h["session"]), str(h["sha256"]))
        except (OSError, ValueError):
            pass
        earlier = (
            sorted(p for p in self.root.iterdir() if p.is_dir() and p.name < session and (p / MANIFEST).exists())
            if self.root.exists()
            else []
        )
        if earlier and (best is None or earlier[-1].name > best[0]):
            best = (earlier[-1].name, sha256_file(earlier[-1] / MANIFEST))
        return best[1] if best else None

    def seal(self, session: str) -> dict[str, Any] | None:
        """Write the session's manifest (last, atomically). None when it is already sealed or has no folder."""
        folder = self.root / session
        if not folder.is_dir() or (folder / MANIFEST).exists():
            return None
        parts = []
        rows_total = 0
        for p in sorted(folder.glob("*.jsonl.gz")):
            with gzip.open(p, "rb") as f:
                rows = sum(1 for _ in f)
            rows_total += rows
            parts.append({"file": p.name, "sha256": sha256_file(p), "rows": rows, "bytes": p.stat().st_size})
        stamp: dict[str, Any] = {"calendar": "ok"}
        try:
            m = json.loads((folder / DEGRADED_MARK).read_text(encoding="utf-8"))
            if isinstance(m, dict) and m.get("calendar") == "degraded":
                stamp = {"calendar": "degraded", "window": m.get("window")}
        except (OSError, ValueError):
            pass
        doc = {
            "v": 1,
            "session": session,
            **stamp,
            "parts": parts,
            "rows": rows_total,
            "previous_manifest_sha256": self.previous_manifest_sha(session),
            "sealed_at": dt.datetime.now(dt.UTC).isoformat(timespec="seconds"),
        }
        atomic_write(folder / MANIFEST, (json.dumps(doc, indent=2, sort_keys=True) + "\n").encode("utf-8"))
        atomic_write(
            self.root / HEAD,
            (json.dumps({"session": session, "sha256": sha256_file(folder / MANIFEST)}) + "\n").encode("utf-8"),
        )
        return doc

    def seal_due(self, now: dt.datetime, grace_s: float = 15.0) -> list[str]:
        """Flush, then seal every unsealed session whose 17:00 close was more than `grace_s` ago."""
        self.flush()
        sealed: list[str] = []
        if not self.root.exists():
            return sealed
        for p in sorted(self.root.iterdir()):
            if p.is_dir() and not (p / MANIFEST).exists():
                try:
                    due = now >= session_end(p.name) + dt.timedelta(seconds=grace_s)
                except ValueError:
                    continue
                if due and self.seal(p.name) is not None:
                    sealed.append(p.name)
        return sealed


def verify(folder: Path) -> list[str]:
    """Problems with a sealed session folder against its manifest; empty when every listed part matches."""
    try:
        doc = json.loads((folder / MANIFEST).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return ["no readable manifest"]
    problems = []
    listed = {p["file"]: p for p in doc.get("parts", [])}
    for name, p in listed.items():
        f = folder / name
        if not f.exists():
            problems.append(f"{name}: missing")
        elif sha256_file(f) != p["sha256"]:
            problems.append(f"{name}: sha256 differs")
    for f in sorted(folder.glob("*.jsonl.gz")):
        if f.name not in listed:
            problems.append(f"{f.name}: not in the manifest")
    return problems
