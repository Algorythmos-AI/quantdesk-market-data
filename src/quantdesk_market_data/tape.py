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

The caller's thread (the event loop, for the service) does no encoding: `record` keeps a reference to the decoded
events with their receive time, and the flush turns them into lines, the same bytes as before (`encode_lines`). The
session key is cached until the session's 17:00 boundary, and whether a session is sealed is asked of the disk at most
once a second per session (this recorder's own `seal` marks it at once; the flush asks again before every part, so a
session sealed by another process never gets a part after its manifest).

Backpressure is bounded and explicit. With `MAX_PENDING_PARTS` parts' worth of rows waiting the writer is behind:
the caller still only wakes it, and `behind` counts it. Only at `MAX_BACKLOG_PARTS` (a memory bound for a writer that
is stuck: a buffered row holds its decoded event, 0.5 to 0.7 KB, so 300,000 rows are about 200 MB of the
container's 1 GB) is a full buffer flushed on the caller's thread as it was before the writer existed, and
`inline_flushes` counts it. No row is dropped for backpressure.

A failed part write (EIO, EROFS, a full disk) pages, keeps `last_error`, and is retried after 5 s, doubling to 5
minutes. Meanwhile rows are still compressed once, by the writer, and held as finished parts (never compressed again,
never flushed on the caller's thread); once `MAX_HELD_BYTES` of parts are held, new rows are dropped and counted in
`write_dropped` rather than growing until the container runs out of memory.
"""

from __future__ import annotations

import collections
import datetime as dt
import gzip
import hashlib
import json
import logging
import os
import shutil
import threading
import time
from collections.abc import Callable, Iterable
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
MAX_PENDING_PARTS: Final = 40  # the writer's high-water mark, in parts of FLUSH_ROWS: beyond it the writer is behind
MAX_BACKLOG_PARTS: Final = 60  # the memory bound, in parts of FLUSH_ROWS: beyond it the caller flushes, as before
WRITE_RETRY_S: Final = 5.0  # after a failed part write, the next try; doubling per failure in a row
WRITE_RETRY_MAX_S: Final = 300.0
MAX_HELD_BYTES: Final = (
    128 * 1024**2
)  # compressed parts held while writes fail; beyond it new rows are dropped, counted
SEALED_RECHECK_S: Final = 1.0  # how long "not sealed" is believed before the disk is asked again
_ENCODE = json.JSONEncoder(separators=(",", ":"), default=str).encode  # what json.dumps(..., these options) calls


def session_key(ts: dt.datetime) -> str:
    """The session an event belongs to: the New York date of (time + 7 h), so 17:00 ET starts the next session."""
    return (require_aware(ts).astimezone(ET) + dt.timedelta(hours=7)).date().isoformat()


def session_end(session: str) -> dt.datetime:
    """When a session closes: 17:00 New York on its date (UTC)."""
    return et(dt.date.fromisoformat(session), SESSION_ROLL_HHMM).astimezone(dt.UTC)


def encode_lines(stream: str, recv_ns: int, events: Iterable[Any]) -> list[str]:
    """The tape lines for events received together: for each, exactly
    `json.dumps({"recv_ns": recv_ns, "stream": stream, "ev": event}, separators=(",", ":"), default=str)`, with the
    shared head encoded once."""
    head = '{"recv_ns":' + _ENCODE(recv_ns) + ',"stream":' + _ENCODE(stream) + ',"ev":'
    return [head + _ENCODE(e) + "}" for e in events]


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
        max_backlog_parts: int = MAX_BACKLOG_PARTS,
        monotonic: Callable[[], float] = time.monotonic,
        max_held_bytes: int = MAX_HELD_BYTES,
    ) -> None:
        self.root = root
        self._degraded = calendar_degraded
        self._pages = pages
        self._min_free = min_free_bytes
        self._flush_rows = flush_rows
        self._max_pending_rows = max(1, max_pending_parts) * flush_rows
        self._max_backlog_rows = max(self._max_pending_rows, max(1, max_backlog_parts) * flush_rows)
        self._monotonic = monotonic
        self._free = free_bytes or (lambda p: shutil.disk_usage(p).free)
        self._lock = threading.Lock()  # the buffers
        self._io_lock = threading.Lock()  # one flush at a time, so two never pick the same part number
        # per (session, stream): (receive time in ns, the events received together), encoded only when flushed
        self._buf: dict[tuple[str, str], list[tuple[int, tuple[Any, ...]]]] = {}
        self._rows: dict[tuple[str, str], int] = {}  # rows buffered per (session, stream)
        self._pending = 0  # rows buffered in all
        self._session_cache: tuple[str, dt.datetime, dt.datetime] | None = None  # key, from, until (UTC)
        self._sealed: set[str] = set()
        self._unsealed_at: dict[str, float] = {}  # session -> monotonic time the disk last said "not sealed"
        self._next: dict[tuple[str, str], int] = {}  # the next part number per (session, stream), after one listing
        # parts compressed and not yet written (a write failed): written in order, never compressed again
        self._held: dict[tuple[str, str], collections.deque[tuple[bytes, int]]] = {}
        self._held_bytes = 0
        self._held_rows = 0
        self._max_held_bytes = max_held_bytes
        self._write_failures = 0
        self._retry_at = 0.0  # monotonic time before which no write is tried again
        self._writer: threading.Thread | None = None
        self._writer_stop = threading.Event()
        self._wake = threading.Event()  # a full buffer is waiting for the writer
        self._idle = threading.Event()  # the writer has written everything it was woken for
        self.stopped_for_disk = False
        self.late_dropped = 0
        self.write_dropped = 0  # rows dropped because writes failed until MAX_HELD_BYTES of parts were waiting
        self.rows_recorded = 0
        self.inline_flushes = 0  # full buffers flushed on the caller's thread because the writer was stuck
        self.behind = 0  # full buffers that found the writer past its high-water mark (the caller only woke it)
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
            return self._pending

    # ---- the sink the stream state calls ----
    def record(self, stream: str, events: list[dict[str, Any]], recv: dt.datetime) -> None:
        """Keep the events (as references; nothing is encoded here) for the next flush."""
        self._add(stream, recv, tuple(events))

    def gap(self, stream: str, event: str, at: dt.datetime) -> None:
        self._add(stream, at, ({"T": "gap", "event": event},))

    def _session(self, at: dt.datetime) -> str:
        """`session_key(at)`, computed once per session: the key holds from the previous 17:00 to this one."""
        c = self._session_cache
        if c is not None and at.tzinfo is not None and c[1] <= at < c[2]:
            return c[0]
        key = session_key(at)
        prev = (dt.date.fromisoformat(key) - dt.timedelta(days=1)).isoformat()
        self._session_cache = (key, session_end(prev), session_end(key))
        return key

    def _is_sealed(self, session: str) -> bool:
        if session in self._sealed:
            return True
        now = self._monotonic()
        seen = self._unsealed_at.get(session)
        if seen is not None and 0 <= now - seen < SEALED_RECHECK_S:
            return False
        if (self.root / session / MANIFEST).exists():
            self._sealed.add(session)
            return True
        self._unsealed_at[session] = now
        return False

    def _add(self, stream: str, at: dt.datetime, events: tuple[Any, ...]) -> None:
        if self.stopped_for_disk or not events:
            return
        key = self._session(at)
        if self._is_sealed(key):
            self.late_dropped += len(events)
            return
        recv_ns = int(at.timestamp() * 1_000_000_000)
        k = (key, stream)
        with self._lock:
            self._buf.setdefault(k, []).append((recv_ns, events))
            n = self._rows[k] = self._rows.get(k, 0) + len(events)
            self._pending += len(events)
            full = n >= self._flush_rows
            if full and self._writer is not None and self._pending < self._max_backlog_rows:
                if self._pending >= self._max_pending_rows:
                    self.behind += 1
                self._idle.clear()
                self._wake.set()
                return
        if not full:
            return
        if self._writer is not None:
            if self.write_backoff:  # writes are failing: the writer compresses once and holds; never the caller
                self._idle.clear()
                self._wake.set()
                return
            self.inline_flushes += 1  # the writer is stuck past the memory bound: the caller writes, as before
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
        """Compress what is buffered (each row once, ever), then write every held part in order. After a write fails
        the held parts wait for the retry time (`write_backoff`) and are written then from the bytes already made:
        a failing disk never makes the recorder compress the same rows again."""
        with self._lock:
            pending, self._buf = self._buf, {}
            self._rows, self._pending = {}, 0
        for (session, stream), chunks in sorted(pending.items()):
            rows = sum(len(events) for _, events in chunks)
            if not rows:
                continue
            if session in self._sealed or (self.root / session / MANIFEST).exists():  # sealed since (the archive job)
                self._sealed.add(session)
                self.late_dropped += rows
                continue
            if self._held_bytes >= self._max_held_bytes:  # the disk has failed for long: the memory bound
                self.write_dropped += rows
                continue
            lines = [line for recv_ns, events in chunks for line in encode_lines(stream, recv_ns, events)]
            body = gzip.compress(("\n".join(lines) + "\n").encode("utf-8"), compresslevel=6, mtime=0)
            self._held.setdefault((session, stream), collections.deque()).append((body, rows))
            self._held_bytes += len(body)
            self._held_rows += rows
        if self._monotonic() < self._retry_at:
            return 0
        return self._write_held()

    def _write_held(self) -> int:
        written = 0
        for key in sorted(self._held):
            session, stream = key
            queue = self._held[key]
            try:
                folder = self.root / session
                if queue and (folder / MANIFEST).exists():
                    self._sealed.add(session)
                    for body, rows in queue:
                        self.late_dropped += rows
                        self._held_bytes -= len(body)
                        self._held_rows -= rows
                    queue.clear()
                if not queue:
                    continue
                folder.mkdir(parents=True, exist_ok=True)
                self._mark_degraded(folder, session)
                if self._free(self.root) < self._min_free:
                    self.stopped_for_disk = True
                    page(self._pages, "md-tape-disk", "TAPE_DISK_LOW", 5)
                    return written
                while queue:
                    body, rows = queue[0]
                    n = self._part_number(folder, session, stream)
                    atomic_write(folder / f"{stream}-{n:04d}.jsonl.gz", body)
                    queue.popleft()
                    self._next[key] = n + 1
                    self._held_bytes -= len(body)
                    self._held_rows -= rows
                    written += rows
                    self.rows_recorded += rows
            except OSError as e:
                self.last_error = e.__class__.__name__
                self._write_failures += 1
                wait = min(WRITE_RETRY_MAX_S, WRITE_RETRY_S * 2 ** min(self._write_failures - 1, 8))
                self._retry_at = self._monotonic() + wait
                page(self._pages, "md-tape-write", "TAPE_WRITE_FAILED", 5)
                return written
        self._held = {k: q for k, q in self._held.items() if q}
        self._write_failures = 0
        self._retry_at = 0.0
        return written

    @property
    def write_backoff(self) -> bool:
        """True while a failed write is waiting for its retry time."""
        return self._monotonic() < self._retry_at

    def held_rows(self) -> int:
        """Rows compressed and waiting to be written (only while writes fail)."""
        return self._held_rows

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
        self._sealed.add(session)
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
                held = any(q for (session, _), q in self._held.items() if session == p.name)
                if due and not held and self.seal(p.name) is not None:  # a part still to write keeps it open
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
