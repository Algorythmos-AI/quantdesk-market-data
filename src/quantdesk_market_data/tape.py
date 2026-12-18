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
with a page, when the disk has less than the configured free space, and every row refused from then on is counted
(`disk`); the flush asks again at most once a minute and recording resumes, with the page resolved, once free space
is back above the minimum plus `DISK_CLEAR_MARGIN_BYTES`. Parts are cut at about `FLUSH_ROWS` rows per flush, so a
part's grouping of rows can differ from before (each part is still a complete gzip JSONL file with the same line
bytes; readers take all parts in order).

Writing is off the caller's thread once `start_writer()` is called (the service does; the archive job does not): a
full buffer wakes one dedicated writer thread, which flushes everything buffered, as parts of about `FLUSH_ROWS` rows
(each part's events are let go once it is encoded, so a large batch never exists twice). Rows keep their order within a feed
because every flush takes the whole buffer under the lock and the flushes themselves are serialised by `_io_lock`. The
part number is cached per session and stream after one directory listing, re-listed only if the cached name exists.

The caller's thread (the event loop, for the service) does no encoding. With the writer running, `record` keeps the
frame as it came off the wire (`_on_frame` passes it when its events, without control messages, are exactly the ones
recorded), and the writer thread sends each part's frames to an encoder process (`tape_worker`), which decodes them
again with the stream's own codec, encodes and compresses them on an interpreter lock of its own, and sends back the
gzip part: the same bytes as before. There are `encoders` processes (`QD_MD_TAPE_ENCODERS`, default `ENCODERS`): a
flush's parts go to them in windows of that many, encoded at once (the first on the writer thread, the others on a
small pool whose threads wait without the lock), and are held in the window's order, so the parts of a session and
stream are written in the order their rows came. Each window's parts are written as soon as the window is encoded (not
once the whole flush is: a large flush then held every part it made, counted against the bound, and nothing reached
the disk until its last part was encoded). The writer shares the interpreter lock with the event loop, which holds it
most of the time at a busy open. Two things then set the writer's rate, both measured (`tests/bench/tape_capacity.py`,
the post-mortem of 2026-12-18 in quantdesk-infra): the work it does a row with the lock held, and, when the loop never
lets go of the lock by itself, the wait for each hand-off (up to the switch interval). The work was 3.8 us a row at one
row a frame (a write and a poll for each of a frame's pieces, a dozen file-system calls a part); it is 0.58 us now: a
part goes to its process as one buffer, and the free space, folders and session flock are asked once per session and
stream a window, not once per part. The wait is left at CPython's 5 ms on purpose: a 1 ms interval let the writer drain
three times faster under a saturated loop, but raised the loop's own lag (p99 120 ms against 20 ms through the
`target` burst), and the live quotes come first. The fixed writer meets the capacity target at 5 ms. A
part a process cannot make (it died, hung past its time or failed) is encoded on the thread that waited for it, so no
row is lost to it; it is counted (`encoder_failures`, and the session in `encoder_failed_sessions`) and logged, and the
process is started again no sooner than a minute later. `/health` shows the tape's encoders degraded meanwhile. Without the writer (the archive job) or without a frame (a gap row), `record` keeps a reference to the decoded
events and the flush turns them into lines (`encode_lines`; an option event's msgpack timestamp or raw bytes, left raw
by the loop's decode, become here the string the loop used to make). The
session key is cached until the session's 17:00 boundary, and whether a session is sealed is asked of the disk at most
once a second per session (this recorder's own `seal` marks it at once). Before writing a session's parts the writer
takes the session's flock (`<root>/locks/<session>.lock`, outside the session folder), asks for the manifest and writes
the parts under it; `seal` writes the manifest under the same flock, and holds only that flock while it reads and hashes
the session (never the writer's lock: the writer goes on with the next session meanwhile). So in any process a part lands before the manifest (and is
listed in it) or not at all (its rows are counted late). The lock files are kept (empty, one per session), the prune
included: removing a flock file safely needs every user of it to agree, so nothing deletes `locks/` or `dropped/`.
A session the prune has taken (its `receipts/<session>.pruned.json` exists) is closed like a sealed one: its folder is
never made again, and rows for it are counted late.

Backpressure is bounded and explicit. With `MAX_PENDING_PARTS` parts' worth of rows waiting the writer is behind:
the caller still only wakes it, and `behind` counts it. Memory is bounded in bytes, by one total: a buffered raw frame
is charged its own length plus `FRAME_OVERHEAD`; buffered decoded events are charged `WIRE_FACTOR` times their frame's
length on the wire, at least `ROW_BYTES` a row (decoded memory measured about 7 times the wire size: about 990 B a SIP
event, 460-600 B an OPRA one; a large event costs less per byte, so it is never under-counted); rows the writer is
encoding at their charge if they are frames (the parent holds the same objects; the text is made in the encoder
process), at `INFLIGHT_FACTOR` times it if they are decoded events (their text is made here); and the compressed parts
held. Each of the `ENCODERS` processes holds
one part at a time, outside this total. Once the total reaches `MAX_BUFFER_BYTES` (checked before each frame, so at most one frame past it) and the
writer has not caught up, the caller never flushes (no encoding, gzip, fsync or lock wait on the loop): it wakes the
writer, and the frame's rows are dropped and counted (`backlog`). Only a recorder with no writer (the archive job)
flushes on the caller.
Measured (tracemalloc, writes failing, a stalled writer, the bound reached): 253 MiB peak for SIP rows of a 1 GiB
container. `close()` encodes for at most `CLOSE_ENCODE_S` (inside the container's 30 s stop grace); rows it has no time
for are counted (`stop`).

A failed part write (EIO, EROFS, a full disk) pages, keeps `last_error`, and is retried after 5 s, doubling to 5
minutes. Meanwhile rows are still compressed once, by the writer, and held as finished parts (never compressed again,
never flushed on the caller's thread). A `<stream>.held` file in the session folder, rewritten on every failed try,
and whenever more parts are held, tells any other process (the archive job) that this one still holds rows for the
session: `seal_due` seals neither a session this recorder holds rows for nor one with a `.held` file younger than
`HELD_MARK_TTL_S`. An older mark is left by a process that died holding rows: `seal_due` counts its rows as dropped
(`stop`) for the session, then removes it before sealing. Once
`MAX_HELD_BYTES` of parts are held, or the total reaches `MAX_BUFFER_BYTES` while writes fail, new rows are dropped
and counted in `write_dropped`; `close()` writes what is held whatever the retry time, and counts what it cannot write
in `stop_dropped`.

Every dropped row (late for a sealed session, a failing disk, a stop, the disk-low latch, a stuck writer at the
bound) is counted per session and written to `<root>/dropped/<session>.json` (outside the session folder: nothing
sealed changes). Every process adds to it by read, add, write under one flock (`dropped/.lock`). `refresh_drops`
(off the loop: at start and every tape-loop pass) reads the files of every session not sealed yet, never lowering a
count, and `/health` reports drops of the current session and of any unsealed one (`open_dropped`), so a restart, or
a count the archive job adds to a past session, still shows. A `.held` mark more than `HELD_MARK_SKEW_S` in the
future counts as stale. A session still unsealed `UNSEALED_PAGE_S` after its close (plus grace) pages once
(`TAPE_SESSION_UNSEALED`); a seal that fails for one session pages (`TAPE_SEAL_FAILED`) and the others go on. `seal` always copies the counts into the manifest
as `dropped_rows` ({} for none), so a session with missing rows never looks complete; rows counted after the seal (a
late part) stay in the dropped file, and p2-report takes the larger of the two per cause. It prints
`complete=unknown` for a manifest without the key (sealed before drops were counted) and no drops in the file. Not counted: rows still
buffered when the process is killed (at most one in-flight batch).
"""

from __future__ import annotations

import collections
import concurrent.futures
import contextlib
import datetime as dt
import fcntl
import gzip
import hashlib
import json
import logging
import os
import shutil
import threading
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any, Final

from quantdesk_core.clock import ET, et, require_aware

from quantdesk_market_data.pages import Pages, page, recovered
from quantdesk_market_data.tape_worker import FRAME_KINDS, EncoderProcess, Frame, WorkerError, encode_part, stop_all
from quantdesk_market_data.window import fixed_window

log = logging.getLogger("qd")
MANIFEST: Final = "manifest.json"
HEAD: Final = "chain-head.json"
DEGRADED_MARK: Final = "calendar-degraded.json"  # written beside the parts while no real calendar is loaded
SESSION_ROLL_HHMM: Final = "17:00"
MIN_FREE_BYTES: Final = 2 * 1024**3
DISK_RECHECK_S: Final = 60.0  # while the disk-low latch is set, free space is asked again at most this often
DISK_CLEAR_MARGIN_BYTES: Final = 1024**3  # the latch clears once free space is the minimum plus this margin
FLUSH_ROWS: Final = 5000
MAX_PENDING_PARTS: Final = 40  # the writer's high-water mark, in parts of FLUSH_ROWS: beyond it the writer is behind
ROW_BYTES: Final = 1024  # memory a buffered row is counted at (measured: 986 B for a SIP event, 462 B for OPRA)
INFLIGHT_ROW_BYTES: Final = 2048  # a row being encoded: its event plus its line, the joined text and its bytes
WIRE_FACTOR: Final = 8  # decoded memory per byte of a frame on the wire (measured about 7 for SIP and OPRA events)
# a decoded row being encoded on this process costs its charge twice: its event, and its share of the part text. A raw
# frame in flight costs its charge once: the parent holds the same frame object, and the text is made in the encoder
# process (charging it twice halved the room the bound leaves at the moment it is needed, a large flush)
INFLIGHT_FACTOR: Final = 2
MAX_BUFFER_BYTES: Final = 256 * 1024**2  # buffered + in flight + held: beyond it the caller flushes, as before
FRAME_OVERHEAD: Final = 256  # what a buffered raw frame costs beyond its bytes (its tuple, object and list slot)
ENCODERS: Final = (
    2  # default encoder processes (`QD_MD_TAPE_ENCODERS`, 1-4): parts of a flush encoded this many at a time
)
MAX_ENCODERS: Final = 4
CLOSE_ENCODE_S: Final = 20.0  # `close()` encodes for at most this long (the stop grace is 30 s); the rest is `stop`
STOP_BUDGET_S: Final = 27.0  # from SIGTERM, `close()` is done by then: the container's stop grace is 30 s
CLOSE_WRITE_S: Final = 5.0  # of that budget, the end is kept for writing the parts encoded (`_write_by`)
CLOSE_REAP_S: Final = 1.0  # and the very end for stopping the encoder process
WRITE_RETRY_S: Final = 5.0  # after a failed part write, the next try; doubling per failure in a row
WRITE_RETRY_MAX_S: Final = 300.0
MAX_HELD_BYTES: Final = MAX_BUFFER_BYTES // 2  # compressed parts held while writes fail; beyond, new rows are dropped
UNSEALED_PAGE_S: Final = 1800.0  # a session still unsealed this long after its close (plus grace) pages
HELD_MARK_SKEW_S: Final = 900.0  # a mark up to this far in the future is fresh (a clock step back, with margin)
LOCK_DIR: Final = "locks"  # <root>/locks/<session>.lock: one flock per session, shared by every process
HELD_MARK_SUFFIX: Final = ".held"  # `<stream>.held` in a session folder: another process holds rows for it
HELD_MARK_TTL_S: Final = 900.0  # a `.held` file older than this is from a process that is gone
DROPPED_DIR: Final = "dropped"  # `<root>/dropped/<session>.json`: rows of the session that were dropped, by cause
SEALED_RECHECK_S: Final = 1.0  # how long "not sealed" is believed before the disk is asked again
# Headroom. The buffer reaching HEADROOM_PAGE of its bound pages (`TAPE_HEADROOM_LOW`, `/health` check `tape_headroom`)
# while no row is lost yet: a burst twice as large would have been dropped. It resolves once the buffer is back
# under HEADROOM_CLEAR. Capacity target and margin: docs/tape-capacity.md.
HEADROOM_PAGE: Final = 0.5
HEADROOM_CLEAR: Final = 0.1
DROP_CAUSES: Final = ("late", "write", "stop", "disk", "backlog")  # the causes a dropped row is counted under


# (receive time in ns, the frame as received or the events received together, memory charge, rows)
_Item = tuple[int, tuple[Any, ...] | Frame, int, int]


def session_key(ts: dt.datetime) -> str:
    """The session an event belongs to: the New York date of (time + 7 h), so 17:00 ET starts the next session."""
    return (require_aware(ts).astimezone(ET) + dt.timedelta(hours=7)).date().isoformat()


def session_end(session: str) -> dt.datetime:
    """When a session closes: 17:00 New York on its date (UTC)."""
    return et(dt.date.fromisoformat(session), SESSION_ROLL_HHMM).astimezone(dt.UTC)


def dropped_path(root: Path, session: str) -> Path:
    """Where the rows dropped from a session are counted (written by the recorder, read by `seal` and p2-report)."""
    return root / DROPPED_DIR / f"{session}.json"


def read_dropped(root: Path, session: str) -> dict[str, int]:
    """The session's dropped counts on disk ({} when there are none). An unreadable file raises OSError."""
    try:
        doc = json.loads(dropped_path(root, session).read_text(encoding="utf-8"))
    except FileNotFoundError:
        return {}
    except ValueError:
        return {}
    return {k: v for k, v in doc.items() if isinstance(k, str) and isinstance(v, int)} if isinstance(doc, dict) else {}


@contextlib.contextmanager
def _dropped_lock(root: Path) -> Iterator[None]:
    """One flock for every dropped file under `root`, shared by every process (the service, the archive job)."""
    (root / DROPPED_DIR).mkdir(parents=True, exist_ok=True)
    fd = os.open(root / DROPPED_DIR / ".lock", os.O_RDWR | os.O_CREAT, 0o644)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        yield
    finally:
        os.close(fd)  # closing releases the lock


@contextlib.contextmanager
def session_lock(root: Path, session: str) -> Iterator[None]:
    """The session's flock (blocking), outside its folder. The service holds it from the manifest check to the end of
    each part's write, and `seal` holds it while it writes the manifest: so in every process a part lands either
    before the manifest (and is in it) or not at all (its rows are counted late)."""
    (root / LOCK_DIR).mkdir(parents=True, exist_ok=True)
    fd = os.open(root / LOCK_DIR / f"{session}.lock", os.O_RDWR | os.O_CREAT, 0o644)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        yield
    finally:
        os.close(fd)  # closing releases the lock


def add_dropped(root: Path, session: str, counts: dict[str, int]) -> dict[str, int]:
    """Add `counts` to the session's dropped file (read, add, write, under the shared lock). Returns the new totals.
    Raises OSError when the file cannot be written: the caller keeps its counts for the next try."""
    with _dropped_lock(root):
        on_disk = read_dropped(root, session)
        total = {c: on_disk.get(c, 0) + counts.get(c, 0) for c in sorted({*on_disk, *counts})}
        atomic_write(dropped_path(root, session), (json.dumps(total, sort_keys=True) + "\n").encode("utf-8"))
    return total


def prune_record_path(root: Path, session: str) -> Path:
    """The prune's record of a session (`prune.py`). It is written before the folder leaves the root, so a session
    with one, whatever its state, is closed: no row may be written for it again."""
    return root / "receipts" / f"{session}.pruned.json"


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
        max_buffer_bytes: int = MAX_BUFFER_BYTES,
        monotonic: Callable[[], float] = time.monotonic,
        max_held_bytes: int | None = None,
        encoders: int = ENCODERS,
    ) -> None:
        self.root = root
        self._degraded = calendar_degraded
        self._pages = pages
        self._min_free = min_free_bytes
        self._flush_rows = flush_rows
        self._max_pending_rows = max(1, max_pending_parts) * flush_rows
        self._max_buffer_bytes = max_buffer_bytes
        self._monotonic = monotonic
        self._free = free_bytes or (lambda p: shutil.disk_usage(p).free)
        self._lock = threading.Lock()  # the buffers
        self._io_lock = threading.Lock()  # one flush at a time, so two never pick the same part number
        # per (session, stream): (receive time in ns, the frame as received or the events, charge, rows), encoded only
        # when flushed
        self._buf: dict[tuple[str, str], list[_Item]] = {}
        self._rows: dict[tuple[str, str], int] = {}  # rows buffered per (session, stream)
        self._pending = 0  # rows buffered in all
        self._inflight = 0  # rows the flush has taken and not yet compressed
        self._pending_bytes = 0  # what the buffered rows are charged (by their frames' size, at least ROW_BYTES a row)
        self._inflight_bytes = 0  # the same for the rows in flight
        self._pending_dec_bytes = (
            0  # of `_pending_bytes`, the decoded rows' (no frame): charged INFLIGHT_FACTOR in flight
        )
        self._inflight_dec_bytes = 0  # of `_inflight_bytes`, the decoded rows'
        self._inflight_sessions: set[str] = set()  # sessions of the rows in flight: `_holds` (a seal waits for them)
        self._session_cache: tuple[str, dt.datetime, dt.datetime] | None = None  # key, from, until (UTC)
        self._sealed: set[str] = set()
        self._unsealed_at: dict[str, float] = {}  # session -> monotonic time the disk last said "not sealed"
        self._next: dict[tuple[str, str], int] = {}  # the next part number per (session, stream), after one listing
        # parts compressed and not yet written (a write failed): written in order, never compressed again
        self._held: dict[tuple[str, str], collections.deque[tuple[bytes, int]]] = {}
        self._held_bytes = 0
        self._held_rows = 0
        self._max_held_bytes = max_buffer_bytes // 2 if max_held_bytes is None else max_held_bytes
        self._marked: set[tuple[str, str]] = set()  # (session, stream) with a `.held` file written by this recorder
        # (session, stream) -> (rows, mtime) of a `.held` file an earlier process left: its rows are added, never lost
        self._inherited: dict[tuple[str, str], tuple[int, float]] = {}
        self._dropped: dict[str, dict[str, int]] = {}  # session -> {"late", "write", "stop"} rows not yet on disk
        self._dropped_dirty: set[str] = set()  # sessions whose dropped file is behind
        self._dropped_seen: dict[str, int] = {}  # session -> rows in its dropped file, as read or written (never lower)
        self._open_sessions: set[str] = set()  # unsealed sessions found by the last `refresh_drops`
        self._unsealed_paged: set[str] = set()
        self._write_failures = 0
        self._retry_at = 0.0  # monotonic time before which no write is tried again
        self._writer: threading.Thread | None = None
        if not 1 <= encoders <= MAX_ENCODERS:
            raise ValueError(f"encoders must be 1 to {MAX_ENCODERS}")
        self._n_encoders = encoders
        self._encoders: list[EncoderProcess] = []  # the encoder processes, once the writer runs (`tape_worker`)
        self._pool: concurrent.futures.ThreadPoolExecutor | None = None  # waits on encoders 2..n (the writer, on 1)
        self._close_by: float | None = None  # set by `close()`: no part is encoded after it (its rows count `stop`)
        self._write_by: float | None = None  # set by `close()`: no part is written after it (counted `stop`)
        self._writer_stop = threading.Event()
        self._wake = threading.Event()  # a full buffer is waiting for the writer
        self._idle = threading.Event()  # the writer has written everything it was woken for
        self.stopped_for_disk = False
        self._disk_checked_at = 0.0  # monotonic time free space was last asked while the latch was set
        self.late_dropped = 0
        self.disk_dropped = 0  # rows refused while the disk-low latch is set
        self.backlog_dropped = 0  # rows refused at the bound while the writer held the io lock (the caller never waits)
        self.write_dropped = 0  # rows dropped because writes failed until the memory bound was reached
        self.stop_dropped = 0  # rows still held, unwritable, when the recorder was closed
        self.rows_recorded = 0
        self.inline_flushes = 0  # kept for the ledger row: with a writer the caller never flushes, so it stays 0
        self.behind = 0  # full buffers that found the writer past its high-water mark (the caller only woke it)
        self.writer_flushes = 0
        self.writer_errors = 0  # flushes on the writer thread that raised something other than an OSError
        self.encoder_failures = 0  # parts an encoder process failed (each then encoded on the thread that waited)
        self.encoder_failed_sessions: set[str] = set()  # sessions with such a part: `/health` degrades for them
        self.last_error: str | None = None
        # headroom (`headroom()`): rows offered to the tape (dropped or kept), the writer's busy seconds, and the
        # highest buffer charge since the last `take_peak` (the heartbeat's) and since the last headroom check
        self.rows_in = 0
        self.writer_busy_s = 0.0
        self._peak_bytes = 0
        self._watch_peak = 0
        self._headroom_day: dt.date | None = None  # New York date `TAPE_HEADROOM_LOW` was paged on, until it clears

    # ---- the writer thread ----
    def start_writer(self) -> None:
        """Write full buffers on a thread of this recorder's own instead of the caller's. Idempotent. The interpreter's
        switch interval is left as it is: a shorter one helps the writer at the event loop's cost (module docstring)."""
        if self._writer is not None:
            return
        self._writer_stop.clear()
        self._idle.clear()
        if not self._encoders:  # each started on the first part it gets that holds a frame
            self._encoders = [EncoderProcess() for _ in range(self._n_encoders)]
        if self._pool is None and self._n_encoders > 1:
            self._pool = concurrent.futures.ThreadPoolExecutor(self._n_encoders - 1, thread_name_prefix="tape-encode")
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
            t0 = time.perf_counter()
            try:
                self.flush()  # an OSError is kept in last_error; anything else must not end the writer
            except Exception as e:  # noqa: BLE001 — the thread goes on, as the stream did when the caller flushed
                self.writer_errors += 1
                log.error("tape writer flush failed", extra={"exc": e.__class__.__name__})
            self.writer_busy_s += time.perf_counter() - t0
            self.writer_flushes += 1
            if not self._wake.is_set():
                self._idle.set()

    def pending_rows(self) -> int:
        with self._lock:
            return self._pending

    def held_rows(self) -> int:
        """Rows compressed and waiting to be written (only while writes fail)."""
        with self._lock:
            return self._held_rows

    def _accounted(self) -> int:
        """The memory the tape holds, in bytes, as counted against MAX_BUFFER_BYTES. Call with `_lock` held."""
        extra = self._inflight_dec_bytes * (INFLIGHT_FACTOR - 1)  # a frame in flight is charged once, an event twice
        return self._pending_bytes + self._inflight_bytes + extra + self._held_bytes

    def encoders_down(self) -> int:
        """Encoder processes of a running writer that are dead or waiting out a failure (`RETRY_AFTER_S`): their parts
        are encoded on a thread of this process meanwhile, at a fraction of the capacity. Read-only (`down`)."""
        return sum(1 for e in list(self._encoders) if e.down)

    def buffer_bytes(self) -> int:
        with self._lock:
            return self._accounted()

    @property
    def max_buffer_bytes(self) -> int:
        return self._max_buffer_bytes

    def take_peak(self) -> int:
        """The highest buffer charge, in bytes, since the last call (the heartbeat's), counting a row refused at the
        bound as the bound itself; then starts again from the charge now."""
        with self._lock:
            peak, self._peak_bytes = self._peak_bytes, self._accounted()
        return peak

    @property
    def headroom_low(self) -> bool:
        """`TAPE_HEADROOM_LOW` is paged and not yet cleared (the buffer has not been back under HEADROOM_CLEAR)."""
        return self._headroom_day is not None

    def _watch_headroom(self) -> None:
        """Page once the buffer has reached HEADROOM_PAGE of its bound since the last check, and resolve once it is back
        under HEADROOM_CLEAR. Called after every flush, off the event loop (a page may touch the disk)."""
        with self._lock:
            now = self._accounted()
            peak, self._watch_peak = max(self._watch_peak, now), now
        bound = self._max_buffer_bytes
        if self._headroom_day is None and peak >= HEADROOM_PAGE * bound:
            self._headroom_day = dt.datetime.now(ET).date()
            log.warning("tape headroom low", extra={"peak_pct": round(100 * peak / bound)})
            page(self._pages, "md-tape-headroom", "TAPE_HEADROOM_LOW", 4)
        elif self._headroom_day is not None and peak < HEADROOM_CLEAR * bound:
            day, self._headroom_day = self._headroom_day, None
            log.info("tape headroom back", extra={"peak_pct": round(100 * peak / bound)})
            recovered(self._pages, "md-tape-headroom", "TAPE_HEADROOM_LOW", day)

    def _drop(self, session: str, cause: str, rows: int) -> None:
        """Count dropped rows, in all and for their session (written to its dropped file by the next flush)."""
        with self._lock:
            if cause == "late":
                self.late_dropped += rows
            elif cause == "write":
                self.write_dropped += rows
            elif cause == "disk":
                self.disk_dropped += rows
            elif cause == "backlog":
                self.backlog_dropped += rows
            else:
                self.stop_dropped += rows
            d = self._dropped.setdefault(session, {"late": 0, "write": 0, "stop": 0})
            d[cause] = d.get(cause, 0) + rows
            self._dropped_dirty.add(session)

    def dropped_in(self, session: str) -> int:
        """Rows of `session` dropped, whatever the cause and whichever process dropped them: its dropped file as last
        read by `refresh_drops` or written here, plus what is not written yet. Never reads the disk (the loop calls it)."""
        with self._lock:
            return self._dropped_seen.get(session, 0) + sum(self._dropped.get(session, {}).values())

    def open_dropped(self, current: str) -> int:
        """Rows dropped from the current session and from every session not sealed yet (the archive counts a dead
        process's rows in a session only after its close: they show here until the manifest carries them)."""
        with self._lock:
            sessions = {current, *self._open_sessions}
        return sum(self.dropped_in(s) for s in sessions)

    def refresh_drops(self, now: dt.datetime | None = None) -> None:
        """Read the dropped file of every open session. Disk reads: call it off the event loop (the service does, at
        start and on every tape-loop pass). A reading never lowers a count.

        Open: a session with drops that is not sealed and can still be: its folder exists without a manifest (sealed in
        time by `seal_due`), or it has no folder and has not closed yet. A session with no folder after its close (the
        disk latch was set before its first part, or a prune removed the folder) has nothing to seal: it is not open,
        and p2-report shows its drops from the dropped file. Sealed sessions are not read again."""
        at = now if now is not None else dt.datetime.now(dt.UTC)
        found: set[str] = set()
        try:
            files = list((self.root / DROPPED_DIR).glob("*.json"))
        except OSError:
            return
        for f in files:
            session = f.name[: -len(".json")]
            try:
                end = session_end(session)
            except ValueError:
                continue
            folder = self.root / session
            if (folder / MANIFEST).exists():
                continue
            if folder.is_dir() or at < end:
                found.add(session)
        with self._lock:
            unwritten = {s for s, d in self._dropped.items() if any(d.values())}
        totals: dict[str, int] = {}
        for session in found | unwritten:
            try:
                totals[session] = sum(read_dropped(self.root, session).values())
            except OSError:
                continue
        with self._lock:
            keep = found | unwritten
            self._dropped_seen = {s: n for s, n in self._dropped_seen.items() if s in keep}  # the rest: closed
            for session, n in totals.items():
                self._dropped_seen[session] = max(self._dropped_seen.get(session, 0), n)
            self._open_sessions = found

    # ---- the sink the stream state calls ----
    def record(
        self,
        stream: str,
        events: list[dict[str, Any]],
        recv: dt.datetime,
        size: int = 0,
        frame: str | bytes | None = None,
    ) -> None:
        """Keep the frame for the next flush, as it came off the wire, or else the events (as references; nothing is
        encoded here). `frame`, when given, is the wire frame whose events, without control messages, are exactly
        `events` (`_on_frame` passes it only then): with the writer running it is kept instead of the events, charged
        its own length plus FRAME_OVERHEAD, and decoded again only by the encoder process. Otherwise the rows are
        charged WIRE_FACTOR times `size`, the frame's length on the wire (at least ROW_BYTES a row)."""
        kind = FRAME_KINDS.get(stream)
        if frame is not None and kind is not None and self._writer is not None and events:
            self._add(stream, recv, Frame(kind, frame), rows=len(events), charge=len(frame) + FRAME_OVERHEAD)
            return
        self._add(stream, recv, tuple(events), size)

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

    def _closed(self, session: str) -> bool:
        """Sealed (its manifest is there) or taken by the prune (its record is there): rows for it are late."""
        return (self.root / session / MANIFEST).exists() or prune_record_path(self.root, session).exists()

    def _add(
        self,
        stream: str,
        at: dt.datetime,
        events: tuple[Any, ...] | Frame,
        size: int = 0,
        rows: int | None = None,
        charge: int | None = None,
    ) -> None:
        n = rows if rows is not None else 0 if isinstance(events, Frame) else len(events)  # a frame's: the loop's count
        if not n:
            return
        self.rows_in += n
        key = self._session(at)
        if self.stopped_for_disk:  # the disk-low latch: nothing more is recorded, and every row is counted
            self._drop(key, "disk", n)
            return
        if self._is_sealed(key):
            self._drop(key, "late", n)
            return
        failing = self._retry_at > 0.0 and self.write_backoff
        cost = max(n * ROW_BYTES, WIRE_FACTOR * size) if charge is None else charge
        item: _Item = (int(at.timestamp() * 1_000_000_000), events, cost, n)
        k = (key, stream)
        with self._lock:
            charged = self._accounted()
            over = charged >= self._max_buffer_bytes
            seen = self._max_buffer_bytes if over else charged + cost  # a refused row counts as the bound
            self._peak_bytes = max(self._peak_bytes, seen)
            self._watch_peak = max(self._watch_peak, seen)
            if not over:
                full = self._append(k, item)
                if not full:
                    return
                if self._writer is not None:  # the writer encodes and writes; the caller only wakes it
                    if self._pending >= self._max_pending_rows:
                        self.behind += 1
                    self._idle.clear()
                    self._wake.set()
                    return
        if not over:  # no writer (the archive job, a test): the caller flushes, as before
            self.flush()
            return
        if failing:  # writes are failing and the tape is at its memory bound: counted, dropped
            self._drop(key, "write", n)
            return
        if self._writer is None:  # no writer (the archive job, a test): the caller flushes, as before
            with self._lock:
                self._append(k, item)
            self.flush()
            return
        # at the bound with a writer that has not caught up: the caller never encodes, compresses, fsyncs or waits on a
        # lock. The writer is woken, the frame's rows are counted and dropped (`backlog`), and the loop goes on.
        self._idle.clear()
        self._wake.set()
        self._drop(key, "backlog", n)

    def _append(self, k: tuple[str, str], item: _Item) -> bool:
        """Buffer one frame. Call with `_lock` held. True when the buffer holds a part's worth of rows."""
        self._buf.setdefault(k, []).append(item)
        n = self._rows[k] = self._rows.get(k, 0) + item[3]
        self._pending += item[3]
        self._pending_bytes += item[2]
        if not isinstance(item[1], Frame):
            self._pending_dec_bytes += item[2]
        return n >= self._flush_rows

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
            self._recheck_disk()
            written = self._flush()
        self._watch_headroom()
        return written

    def _recheck_disk(self) -> None:
        """While the disk-low latch is set, ask for free space at most once every `DISK_RECHECK_S` (from the flush,
        never on the caller's thread), and clear the latch once it is back above the minimum plus a margin. Rows
        refused while it was set stay counted (`disk`)."""
        if not self.stopped_for_disk or self._monotonic() - self._disk_checked_at < DISK_RECHECK_S:
            return
        self._disk_checked_at = self._monotonic()
        try:
            free = self._free(self.root)
        except OSError:
            return
        if free >= self._min_free + DISK_CLEAR_MARGIN_BYTES:
            self.stopped_for_disk = False
            log.info("tape disk latch cleared", extra={"free_bytes": free})
            recovered(self._pages, "md-tape-disk", "TAPE_DISK_LOW")

    def close(self, stop_by: float | None = None) -> int:
        """Stop the writer and write everything, held parts included, whatever the retry time, by `stop_by` (monotonic;
        the service passes its SIGTERM time plus `STOP_BUDGET_S`, so the shutdown before this call is paid for;
        default `STOP_BUDGET_S` from now). Encoding stops `CLOSE_WRITE_S` before it (and at most `CLOSE_ENCODE_S`
        from now), writing at `CLOSE_REAP_S` before it. Before any part is written the drop counts are persisted
        and the held parts marked, so a SIGKILL in the middle loses no row uncounted (the mark is counted `stop` by
        the seal). Rows that cannot be written in time are logged and counted (`stop_dropped`, and in their
        session's dropped file if the disk allows)."""
        now = self._monotonic()
        by = now + STOP_BUDGET_S if stop_by is None else stop_by
        # one deadline for every encoding from now on, the writer's flush in progress included (it checks it per part,
        # and the encoder process gives up a part in flight at it)
        self._close_by = min(now + CLOSE_ENCODE_S, by - CLOSE_WRITE_S)
        self._write_by = by - CLOSE_REAP_S
        for enc in self._encoders:
            enc.cap_at = self._close_by
        self.stop_writer()
        with self._io_lock:
            written = self._flush(force=True)
            stop_all(self._encoders, wait_s=max(0.0, min(2.0, by - self._monotonic())))  # one shared deadline
            self._encoders = []  # a flush after this one (a seal already under way) encodes on its own thread
            if self._pool is not None:
                self._pool.shutdown(wait=True)
                self._pool = None
            self._close_by = self._write_by = None
            with self._lock:
                left = [(k, sum(r for _, r in q)) for k, q in self._held.items() if q]
            for (session, _), rows in left:
                self._drop(session, "stop", rows)
            if left:
                log.error("tape rows lost at stop", extra={"rows": sum(r for _, r in left)})
                self._persist_dropped()
                with self._lock:
                    recorded = [k for k, _ in left if k[0] not in self._dropped_dirty]
                for k in recorded:  # counted in the dropped file: the mark would count them again at seal
                    self._unmark(k)
                with self._lock:  # counted: they are not held any more
                    for k, _ in left:
                        q = self._held.pop(k)
                        self._held_bytes -= sum(len(b) for b, _ in q)
                        self._held_rows -= sum(r for _, r in q)
        return written

    def _flush(self, force: bool = False) -> int:
        """Compress what is buffered (each row once, ever), then write every held part in order. After a write fails
        the held parts wait for the retry time (`write_backoff`; `force` ignores it) and are written then from the
        bytes already made: a failing disk never makes the recorder compress the same rows again."""
        with self._lock:
            pending, self._buf = self._buf, {}
            self._inflight_sessions = {k[0] for k in pending}
            self._rows, self._pending = {}, 0
            self._inflight = sum(item[3] for chunks in pending.values() for item in chunks)
            self._inflight_bytes, self._pending_bytes = self._pending_bytes, 0
            self._inflight_dec_bytes, self._pending_dec_bytes = self._pending_dec_bytes, 0
        held_more = False
        written = 0
        try:
            window: list[tuple[tuple[str, str], list[_Item], int, int, int]] = []  # encoded together, kept in order
            for key in sorted(pending):
                session = key[0]
                frames = collections.deque(pending.pop(key))
                while frames:
                    # one part of about `flush_rows` rows (a frame is never split); its events are let go once encoded
                    part: list[_Item] = []
                    rows = charge = dec = 0
                    while frames and (not part or rows < self._flush_rows):
                        part.append(frames.popleft())
                        rows += part[-1][3]
                        charge += part[-1][2]
                        dec += 0 if isinstance(part[-1][1], Frame) else part[-1][2]
                    if session in self._sealed or self._closed(session):  # sealed (archive job) or pruned
                        self._sealed.add(session)
                        self._drop(session, "late", rows)
                    elif self._held_bytes >= self._max_held_bytes:  # the disk has failed for long: the memory bound
                        self._drop(session, "write", rows)
                    elif self._close_by is not None and self._monotonic() >= self._close_by:  # `close()` is out of time
                        self._drop(session, "stop", rows)
                    else:
                        window.append((key, part, rows, charge, dec))
                        if len(window) < max(1, len(self._encoders)):
                            continue
                        held_more |= self._encode_window(window)
                        window = []
                        written += self._write_as_encoded()
                        continue
                    del part
                    self._let_go(rows, charge, dec)
            if window:
                held_more |= self._encode_window(window)
                written += self._write_as_encoded()
        finally:
            with self._lock:
                self._inflight = self._inflight_bytes = self._inflight_dec_bytes = 0
                self._inflight_sessions = set()
        if self._write_by is not None:  # closing: what may be lost to a SIGKILL is counted (or marked) first
            self._persist_dropped()
            self._mark_held()
        if force or self._monotonic() >= self._retry_at:
            written += self._write_held()
        elif held_more:
            self._mark_held()  # in the backoff: the marks say how many rows are held now
        self._persist_dropped()
        return written

    def _let_go(self, rows: int, charge: int, dec: int = 0) -> None:
        with self._lock:
            self._inflight -= rows
            self._inflight_bytes -= charge
            self._inflight_dec_bytes -= dec

    def _write_as_encoded(self) -> int:
        """Write the window just encoded at once, while the next one waits: a large flush no longer holds every part it
        makes until the last is encoded (the memory bound counted them all, and nothing reached the disk meanwhile).
        Not while a failed write waits for its retry time (the parts stay held, as before), and not while `close()` runs
        (its flush counts and marks what it holds before it writes anything)."""
        if self._write_by is not None or self._monotonic() < self._retry_at:
            return 0
        return self._write_held()

    def _encode_window(self, window: list[tuple[tuple[str, str], list[_Item], int, int, int]]) -> bool:
        """Encode the parts of `window` at once, one per encoder process (the first on this thread, the others on the
        pool's), then hold them in the window's order: parts are written in the order their rows came, whichever
        process finished first. A part that cannot be encoded is counted (`write`) and the others are held."""
        encs: list[EncoderProcess | None] = list(self._encoders) or [None]
        pool = self._pool
        futures: dict[int, concurrent.futures.Future[tuple[bytes, int] | None]] = {}
        if pool is not None:
            for i, (key, part, rows, _, _) in enumerate(window[1 : len(encs)], start=1):
                futures[i] = pool.submit(self._encode, key, part, rows, encs[i])
        bodies: list[tuple[bytes, int] | None] = []
        try:
            for i, (key, part, rows, _, _) in enumerate(window):
                if i in futures:
                    try:
                        bodies.append(futures[i].result())
                    except Exception as e:  # noqa: BLE001 — `_encode` catches its own; this is the last guard, never a batch
                        log.error("tape part not encodable", extra={"exc": e.__class__.__name__, "rows": window[i][2]})
                        bodies.append(None)
                else:
                    bodies.append(self._encode(key, part, rows, encs[i] if i < len(encs) else None))
        finally:  # never leave a pool thread on an encoder's pipe: the next flush would use it from two threads
            concurrent.futures.wait(futures.values())
        held_more = False
        for ((session, stream), part, rows, charge, dec), made in zip(window, bodies, strict=True):
            if made is None:  # could not be encoded at all: counted
                self._drop(session, "write", rows)
            else:
                body, got = made
                if got < rows:  # the thread's own encoding left out what it could not decode: counted
                    self._drop(session, "write", rows - got)
                with self._lock:
                    self._held.setdefault((session, stream), collections.deque()).append((body, got))
                    self._held_bytes += len(body)
                    self._held_rows += got
                held_more = True
            part.clear()
            self._let_go(rows, charge, dec)
        return held_more

    def _encode(
        self, key: tuple[str, str], part: list[_Item], rows: int, enc: EncoderProcess | None
    ) -> tuple[bytes, int] | None:
        """The part's gzip bytes: from encoder process `enc` when the part holds a frame and the process is up (or may
        be started), else encoded here. A failure of the process is logged and counted, and the part is encoded here:
        no row is lost to it. While `close()` runs, the process gets no longer than what is left of its deadline.
        None when the part cannot be encoded at all (an event `json` refuses): the caller counts its rows, and the
        rest of the batch goes on."""
        session, stream = key
        items = [(recv_ns, payload, n) for recv_ns, payload, _, n in part]
        if enc is not None and enc.available and any(isinstance(p, Frame) for _, p, _ in items):
            left = None if self._close_by is None else self._close_by - self._monotonic()
            try:
                return enc.encode(stream, items, rows, timeout_s=left), rows  # the process checked the count
            except WorkerError:
                with self._lock:
                    self.encoder_failures += 1
                    self.encoder_failed_sessions.add(session)
                log.error("tape encoder process failed", extra={"error": enc.last_error, "rows": rows})
        try:
            return encode_part(stream, items)
        except Exception as e:  # noqa: BLE001 — one part that cannot be encoded never costs the rest of the batch
            log.error("tape part not encodable", extra={"exc": e.__class__.__name__, "rows": rows})
            return None

    def _write_held(self) -> int:
        """Write every held part in order. The manifest is asked about under the session's flock before the parts of a
        session are written: a session sealed meanwhile (by the archive job) gets nothing more, and its rows are counted
        as late. The free space, the folders and the flock are asked for once per session and stream, not once per
        part: the writer's work with the interpreter lock held is what limits it at a busy open (the module docstring);
        the parts of one window are a few of one session."""
        written = 0
        with self._lock:
            keys = sorted(k for k, q in self._held.items() if q)
        if not keys:
            return written
        try:
            self.root.mkdir(parents=True, exist_ok=True)  # the root; a session folder waits for the manifest check
        except OSError as e:
            return written + self._write_failed(e)
        for key in keys:
            session, stream = key
            queue = self._held[key]
            try:
                folder = self.root / session
                if self._write_by is not None and self._monotonic() >= self._write_by:
                    return written  # out of time at close: the rest stays held, marked, and is counted `stop`
                if self._free(self.root) < self._min_free:
                    if not self.stopped_for_disk:
                        self._disk_checked_at = self._monotonic()
                    self.stopped_for_disk = True
                    page(self._pages, "md-tape-disk", "TAPE_DISK_LOW", 5)
                    self._mark_held()  # the rows stay held: no other process may seal over them
                    return written
                with session_lock(self.root, session):  # no seal, in any process, between the check and the writes
                    if self._closed(session):  # checked before the folder is made: a pruned one never returns
                        self._sealed.add(session)
                        with self._lock:
                            for b, r in queue:
                                self._held_bytes -= len(b)
                                self._held_rows -= r
                            dropped = sum(r for _, r in queue)
                            queue.clear()
                        self._drop(session, "late", dropped)
                        self._unmark(key)
                        continue
                    folder.mkdir(parents=True, exist_ok=True)
                    self._mark_degraded(folder, session)
                    while queue:
                        if self._write_by is not None and self._monotonic() >= self._write_by:
                            return written  # out of time at close: as above
                        body, rows = queue[0]
                        n = self._part_number(folder, session, stream)
                        atomic_write(folder / f"{stream}-{n:04d}.jsonl.gz", body)
                        with self._lock:
                            queue.popleft()
                            self._held_bytes -= len(body)
                            self._held_rows -= rows
                        self._next[key] = n + 1
                        written += rows
                        self.rows_recorded += rows
                self._unmark(key)
            except OSError as e:
                return written + self._write_failed(e)
        with self._lock:
            self._held = {k: q for k, q in self._held.items() if q}
        self._write_failures = 0
        self._retry_at = 0.0
        return written

    def _write_failed(self, e: OSError) -> int:
        """A part could not be written: page, keep the error, and wait before the next try (doubling to 5 minutes)."""
        self.last_error = e.__class__.__name__
        self._write_failures += 1
        wait = min(WRITE_RETRY_MAX_S, WRITE_RETRY_S * 2 ** min(self._write_failures - 1, 8))
        self._retry_at = self._monotonic() + wait
        page(self._pages, "md-tape-write", "TAPE_WRITE_FAILED", 5)
        self._mark_held()
        return 0

    def _mark_held(self) -> None:
        """Write (or refresh) `<stream>.held` in each session folder this recorder holds parts for."""
        with self._lock:
            held = [(k, sum(r for _, r in q)) for k, q in self._held.items() if q]
        for (session, stream), rows in held:
            if prune_record_path(self.root, session).exists():
                continue  # pruned since its rows were held: no folder is made for it (the write counts them late)
            key = (session, stream)
            mark = self.root / session / f"{stream}{HELD_MARK_SUFFIX}"
            try:
                if key not in self._marked and key not in self._inherited and mark.exists():
                    self._inherited[key] = (_mark_rows(mark), mark.stat().st_mtime)  # an earlier process's: kept
                (self.root / session).mkdir(parents=True, exist_ok=True)
                total = rows + self._inherited.get(key, (0, 0.0))[0]
                atomic_write(mark, f'{{"rows":{total}}}\n'.encode())
                self._marked.add(key)
            except OSError:
                pass  # the disk is failing: the archive job may seal over these rows, which are then counted late

    def _unmark(self, key: tuple[str, str]) -> None:
        """This recorder holds nothing more for `key`. A count inherited from an earlier process stays in the mark, with
        that mark's old time, so the seal counts it (`stop`) as it would have."""
        if key in self._marked:
            mark = self.root / key[0] / f"{key[1]}{HELD_MARK_SUFFIX}"
            try:
                if key in self._inherited:
                    rows, mtime = self._inherited[key]
                    atomic_write(mark, f'{{"rows":{rows}}}\n'.encode())
                    os.utime(mark, (mtime, mtime))
                else:
                    mark.unlink(missing_ok=True)
                self._marked.discard(key)
            except OSError:
                pass

    def _persist_dropped(self) -> None:
        """Write the dropped file of every session whose drop counts changed. A failure leaves it for the next flush."""
        with self._lock:
            todo = {s: dict(self._dropped[s]) for s in self._dropped_dirty}
            self._dropped_dirty.clear()
        for session, counts in todo.items():
            try:  # added to what is on disk (another process may have counted too), never overwriting it
                total = add_dropped(self.root, session, counts)
            except OSError:
                with self._lock:
                    self._dropped_dirty.add(session)
                continue
            with self._lock:
                d = self._dropped[session]
                for c, n in counts.items():
                    d[c] -= n  # what was written; anything dropped meanwhile stays for the next write
                if any(d.values()):
                    self._dropped_dirty.add(session)
                self._dropped_seen[session] = max(self._dropped_seen.get(session, 0), sum(total.values()))

    @property
    def write_backoff(self) -> bool:
        """True while a failed write is waiting for its retry time."""
        return self._monotonic() < self._retry_at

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
        """Write the session's manifest (last, atomically), holding the session's lock so no part lands meanwhile.
        None when it is already sealed or has no folder."""
        if not (self.root / session).is_dir():
            return None
        with session_lock(self.root, session):
            return self._seal(session)

    def _seal(self, session: str) -> dict[str, Any] | None:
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
        # rows of this session that were dropped, by cause ({} for none): a session with any never looks complete, and a
        # manifest without the key (sealed before drops were counted) reads as unknown
        stamp["dropped_rows"] = read_dropped(self.root, session)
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
        """Flush, then seal every unsealed session whose 17:00 close was more than `grace_s` ago.

        A seal reads and hashes every part of its session (about 10 GB in 150,000-250,000 parts: many minutes). It holds
        that session's flock, never the writer's lock: the writer goes on writing the next session's rows meanwhile.
        (Holding the writer's lock there stopped the tape for the whole seal, 17 minutes on 2026-12-17, while the next
        session's rows filled the buffer.) The session's flock is enough: a part of it is written only under that flock,
        and whether this recorder holds parts of it is asked again under the flock, just before the seal."""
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
                if not due:
                    continue
                if not self._holds(p.name) and not self._held_elsewhere(p):
                    try:
                        self._fold_stale_marks(p)
                    except OSError:
                        pass  # the loss cannot be recorded: the session stays unsealed until the next try
                    else:
                        try:
                            doc = self._seal_unless_held(p.name)
                        except OSError:  # this session only (an unreadable dropped file, say): page, go on
                            log.error("tape seal failed", extra={"session": p.name})
                            page(self._pages, f"md-tape-seal-failed-{p.name}", "TAPE_SEAL_FAILED", 4)
                            doc = None
                        if doc is not None:
                            sealed.append(p.name)
                            self._page_if_incomplete(p.name, doc)
                            continue
                overdue = now >= session_end(p.name) + dt.timedelta(seconds=grace_s + UNSEALED_PAGE_S)
                if overdue and p.name not in self._unsealed_paged:
                    self._unsealed_paged.add(p.name)  # once per session here; the pager keeps it once across runs
                    page(self._pages, f"md-tape-unsealed-{p.name}", "TAPE_SESSION_UNSEALED", 4)
        return sealed

    def _page_if_incomplete(self, session: str, doc: dict[str, Any]) -> None:
        """A session sealed with dropped rows pages `TAPE_SESSION_INCOMPLETE` once, with its date and the cause that
        dropped the most (`backlog`: the writer did not keep up; `write`: the disk refused parts; `stop`: rows held at a
        stop; `late`: rows after the seal; `disk`: the disk-low latch). The service seals at 17:00:15 New York, the
        next morning in Sydney; the live drop page (qd-md-live) may have been missed or silenced by then."""
        raw = doc.get("dropped_rows")
        counts = {c: n for c, n in (raw if isinstance(raw, dict) else {}).items() if isinstance(n, int) and n > 0}
        if not counts:
            return
        top = max(counts, key=lambda c: counts[c])
        cause = top if top in DROP_CAUSES else "other"
        log.error(
            "tape session incomplete", extra={"session": session, "dropped": sum(counts.values()), "cause": cause}
        )
        page(self._pages, f"md-tape-incomplete-{session}", "TAPE_SESSION_INCOMPLETE", 4, f"{session} {cause}")

    def _holds(self, session: str) -> bool:
        """This recorder holds rows of `session` not yet written: parts held after a failed write, or rows buffered or
        in flight (none after the flush that starts `seal_due`, unless the disk refused them)."""
        with self._lock:
            return (
                session in self._inflight_sessions
                or any(q for (s, _), q in self._held.items() if s == session)
                or any(k[0] == session for k in self._buf)
            )

    def _seal_unless_held(self, session: str) -> dict[str, Any] | None:
        """`seal`, unless this recorder came to hold rows of the session meanwhile (asked under its flock)."""
        if not (self.root / session).is_dir():
            return None
        with session_lock(self.root, session):
            return None if self._holds(session) else self._seal(session)

    def _fold_stale_marks(self, folder: Path) -> None:
        """A stale `.held` file: its process died holding those rows. They are counted as dropped (`stop`) in the
        session's dropped file, then the mark is removed (a sealed folder keeps none). If the count cannot be written
        the mark stays, and so does the session: unsealed until the next try."""
        marks = sorted(folder.glob(f"*{HELD_MARK_SUFFIX}"))
        if not marks:
            return
        lost = sum(_mark_rows(m) for m in marks)
        add_dropped(self.root, folder.name, {"stop": lost})
        log.error("tape rows lost by an earlier process", extra={"rows": lost})
        for m in marks:
            m.unlink(missing_ok=True)

    def _held_elsewhere(self, folder: Path) -> bool:
        """A `.held` file younger than HELD_MARK_TTL_S: another process still holds rows for this session. A mark up
        to HELD_MARK_SKEW_S in the future is fresh (the clock stepped back); one further ahead (a forged file, a big
        step) is stale: it must not keep a session open for ever."""
        for m in folder.glob(f"*{HELD_MARK_SUFFIX}"):
            try:
                if -HELD_MARK_SKEW_S <= time.time() - m.stat().st_mtime < HELD_MARK_TTL_S:
                    return True
            except OSError:
                continue
        return False


def _mark_rows(mark: Path) -> int:
    """The rows a `.held` file counts; an unreadable one still means a loss (1), as at seal."""
    try:
        doc = json.loads(mark.read_text(encoding="utf-8"))
        rows = doc.get("rows") if isinstance(doc, dict) else None
        return rows if isinstance(rows, int) and rows > 0 else 1
    except (OSError, ValueError):
        return 1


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
