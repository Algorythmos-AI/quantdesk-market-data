"""The capacity gate: the tape writer's drain must not collapse when the event loop is saturated.

What lost rows on 2026-12-09 to 2026-12-18 was not a lack of CPU. The event loop holds the interpreter lock most of
the time in the open's busiest seconds, and the writer thread needs it for its own work. Two things set the writer's
drain then, both measured on a developer Mac (one encoder, one row a frame):

- the work it does a row holding the lock: 3.8 us before the fix (a pipe write and a poll per frame piece, a dozen
  file-system calls per part), 0.58 us after it;
- with the loop never letting go by itself, the wait for each hand-off, up to the switch interval: CPython's 5 ms
  before, 1 ms now (`tape.SWITCH_INTERVAL_S`, set by `start_writer`).

Drain with the loop saturated, over the drain with it idle: 0.01 before the fix, 0.08 with the work fixed but the 5 ms
interval, 0.47 with both. A rate in rows/s would depend on the machine CI runs on; this ratio does not, so it is the
gate. The full benchmark, in the service's container limits with the `target` burst, is the pre-release check
(`tests/bench/run_capacity.sh`, docs/tape-capacity.md).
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
LOOP_BUSY = 1.0  # the share of every 10 ms the stand-in event loop holds the lock: saturated (the open's worst)
MIN_RATIO = 0.2  # saturated drain / idle drain: 0.01 before the fix, 0.08 without the 1 ms interval, 0.47 after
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
            if busy < 1:  # a saturated loop never lets go of the lock by itself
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


def test_the_writers_drain_holds_up_while_the_event_loop_is_saturated(tmp_path: Path) -> None:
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
