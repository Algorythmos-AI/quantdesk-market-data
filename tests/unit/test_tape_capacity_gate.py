"""The capacity gate: the tape writer's drain must not collapse when the event loop is busy.

What lost rows on 2026-12-09 to 2026-12-18 was not a lack of CPU. The event loop holds the GIL most of the time in
the open's busiest seconds, so the writer thread's rate is its share of the GIL divided by the work it does per row
holding it: 3.8 us at one row a frame before the fix (a pipe write and a poll per frame piece, a dozen file-system calls
per part), 0.58 us after it. The old drain fell from ~90,000 rows/s with the loop idle to ~27,000 with the loop 90% busy
(a ratio of 0.28-0.34 on a developer Mac; 0.16 at 95%), and a shorter switch interval did not change it. The fix (one
buffer a part, parts written as encoded, file-system calls once a session and stream) keeps the ratio at ~0.63.

A rate in rows/s would depend on the machine CI runs on; this ratio does not, so it is the gate: a change that makes
the writer hand the GIL back and forth per frame or per part again fails here. The full benchmark, in the service's
container limits with the `target` burst, is the pre-release check (`tests/bench/run_capacity.sh`, docs/tape-capacity.md).
"""

from __future__ import annotations

import datetime as dt
import random
import threading
import time
from pathlib import Path

import msgpack

from bench_stream_cpu import opra_events
from quantdesk_market_data.tape import TapeRecorder

ROWS = 30_000
LOOP_BUSY = 0.9  # the share of every 10 ms the stand-in event loop holds the GIL (the open's busiest seconds)
MIN_RATIO = 0.45  # busy drain / idle drain: before the fix 0.28-0.34, after it 0.63-0.64 (Mac M4, 1 encoder)
ATTEMPTS = 3  # a loaded CI runner only lowers a ratio: the best of three is the code's, not the neighbours'
T = dt.datetime(2026, 12, 18, 15, 0, tzinfo=dt.UTC)


def drain_rate(tmp: Path, frames: list[bytes], busy: float) -> float:
    """Rows/s at which the writer drains a backlog of one-row OPRA frames while another thread holds the GIL `busy` of
    every 10 ms. The backlog is built with the writer held off, then let go."""
    rec = TapeRecorder(tmp, free_bytes=lambda p: 10**12, encoders=1, max_buffer_bytes=10**10)
    rec.start_writer()
    stop = threading.Event()

    def loop() -> None:
        while not stop.is_set():
            t0 = time.perf_counter()
            while time.perf_counter() - t0 < 0.010 * busy:
                pass
            time.sleep(0.010 * (1 - busy))

    try:
        rec.record("opra", [None], T, size=len(frames[0]), frame=frames[0])  # type: ignore[list-item]
        rec.flush()  # the encoder process started and warm
        base = rec.rows_recorded
        with rec._io_lock:  # the writer waits while the backlog is built
            for f in frames[1:]:
                rec.record("opra", [None], T, size=len(f), frame=f)  # type: ignore[list-item]
            th = threading.Thread(target=loop, daemon=True)
            if busy:
                th.start()
            t0 = time.monotonic()
        rec._wake.set()
        while rec.pending_rows() or rec._inflight or rec.held_rows():
            if time.monotonic() - t0 > 60:
                raise AssertionError("the writer did not drain the backlog in 60 s")
            time.sleep(0.002)
        secs = time.monotonic() - t0
    finally:
        stop.set()
        rec.close()
    return (rec.rows_recorded - base) / secs


def test_the_writers_drain_holds_up_while_the_event_loop_is_busy(tmp_path: Path) -> None:
    events = opra_events(ROWS, random.Random(7))
    frames = [bytes(msgpack.packb([e])) for e in events]
    seen: list[tuple[float, float]] = []
    for i in range(ATTEMPTS):
        idle = drain_rate(tmp_path / f"idle{i}", frames, 0.0)
        busy = drain_rate(tmp_path / f"busy{i}", frames, LOOP_BUSY)
        seen.append((idle, busy))
        if busy / idle >= MIN_RATIO:
            return
    raise AssertionError(
        f"the tape writer's drain collapses under a busy event loop: (idle, busy) rows/s {seen}, best ratio "
        f"{max(b / i for i, b in seen):.2f} < {MIN_RATIO}"
    )
