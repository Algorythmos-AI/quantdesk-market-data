"""The tape writer's capacity at a busy open (post-mortem 2026-12-18, `tests/bench/tape_capacity.py`).

The writer thread shares the interpreter lock with the event loop, which holds it most of the time in an OPRA burst.
So the writer's rate at the open was set by the work it did a row with the lock held (3.8 us at one row a frame,
measured) and, with the loop saturated, by the wait for each hand-off (up to the switch interval), not by the CPU left: a part went to its encoder process in two writes and two polls a frame,
a flush held every part until the last was encoded, and each part asked the disk, the folders and the session's flock
again. Each test here pins one of those, and fails on the recorder before the fix.
"""

from __future__ import annotations

import collections
import datetime as dt
import math
import os
import threading
from collections.abc import Callable
from pathlib import Path
from typing import Any

import msgpack
import pytest

from quantdesk_market_data import tape, tape_worker
from quantdesk_market_data.state import MarketState
from quantdesk_market_data.streams import opra_client
from quantdesk_market_data.tape import FRAME_OVERHEAD, TapeRecorder
from quantdesk_market_data.tape_worker import EncoderProcess, Frame
from tests.helpers import KEY, SECRET

T = dt.datetime(2026, 11, 30, 15, 0, tzinfo=dt.UTC)  # Monday 10:00 New York
TS = msgpack.Timestamp.from_unix_nano(1_796_050_800_000_000_123)


def noting[R](seen: list[str], what: str, fn: Callable[..., R]) -> Callable[..., R]:
    """`fn`, which first notes `what` in `seen`."""

    def call(*a: Any) -> R:
        seen.append(what)
        return fn(*a)

    return call


def one_row_frame(i: int) -> bytes:
    """An option frame of one quote, as OPRA sends most of them outside the largest bursts."""
    return bytes(msgpack.packb([{"T": "q", "S": f"ROOTA261218C{i % 997:08d}", "t": TS, "bp": 1.25, "ap": 1.3}]))


def test_a_part_goes_to_its_encoder_process_in_a_few_writes_not_two_a_frame(monkeypatch: pytest.MonkeyPatch) -> None:
    items = [(1, Frame(tape_worker.KIND_MSGPACK, one_row_frame(i)), 1) for i in range(2000)]
    size = sum(len(p) for p in tape_worker._request("opra", items))
    enc = EncoderProcess()
    calls: list[int] = []
    real = os.write

    def counting(fd: int, data: Any) -> int:
        calls.append(fd)
        return real(fd, data)

    try:
        enc.encode("opra", items, 2000)  # started, warm
        monkeypatch.setattr(os, "write", counting)
        enc.encode("opra", items, 2000)
    finally:
        enc.stop()
    # one write when the pipe holds the request (Linux, `PIPE_BYTES`), a few of 16-64 KiB where it does not (macOS);
    # before the fix: 4,000, two a frame, each a wait for the interpreter lock at a busy open
    assert len(calls) <= 2 * math.ceil(size / 16384) + 2  # a full pipe can cost a refused write and a poll


def test_a_large_flush_writes_each_window_as_it_is_encoded_not_after_the_last(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    seen: list[str] = []
    real_write = tape.atomic_write
    monkeypatch.setattr(tape, "atomic_write", noting(seen, "write", real_write))
    rec = TapeRecorder(tmp_path, free_bytes=lambda p: 10**12, flush_rows=100, encoders=1, max_pending_parts=10**6)
    real_window = rec._encode_window
    monkeypatch.setattr(rec, "_encode_window", noting(seen, "encode", real_window))
    rec.start_writer()
    with rec._io_lock:  # the writer waits: the rows of 10 parts are one flush
        for i in range(1000):
            rec.record("opra", [{"T": "q", "S": "X", "i": i}], T)
    assert rec.wait_idle(30.0)
    rec.close()
    parts = [x for x in seen if x == "write" or x == "encode"]
    assert parts.count("encode") == 10 and parts.count("write") >= 10
    # the first part is on disk before the second is encoded (before the fix: ten encodes, then ten writes)
    assert parts.index("write") < [i for i, x in enumerate(parts) if x == "encode"][1]
    assert rec.rows_recorded == 1000


def test_frames_in_flight_are_charged_once_and_decoded_events_twice(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    rec = TapeRecorder(tmp_path, free_bytes=lambda p: 10**12, flush_rows=10**6, encoders=1)
    rec.start_writer()
    client = opra_client(KEY, SECRET, MarketState(sink=rec, now=lambda: T), now=lambda: T)
    frames = [one_row_frame(i) for i in range(500)]
    for f in frames:
        client._on_frame(f)
    charge = sum(len(f) + FRAME_OVERHEAD for f in frames)
    assert rec.buffer_bytes() == charge
    during: list[int] = []
    real_window = rec._encode_window

    def charged_then_encode(w: Any) -> bool:
        during.append(rec.buffer_bytes())
        return real_window(w)

    monkeypatch.setattr(rec, "_encode_window", charged_then_encode)
    rec.flush()
    # the parent holds the same frames in flight: no second copy exists (before the fix: twice, so a large flush
    # halved what the bound let in at the moment it was needed)
    assert during == [charge]
    rec.record("opra", [{"T": "q", "S": "X"}], T)  # an event without its frame: its text is made on this process
    during.clear()
    rec.flush()
    assert during == [2 * tape.ROW_BYTES]
    rec.close()


def test_the_disk_folders_and_session_lock_are_asked_once_per_session_and_stream_not_once_per_part(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    asked: list[str] = []
    rec = TapeRecorder(tmp_path, free_bytes=noting(asked, "free", lambda p: 10**12), flush_rows=10, encoders=3)
    real_lock = tape.session_lock
    monkeypatch.setattr(tape, "session_lock", noting(asked, "lock", real_lock))
    with rec._io_lock:
        rec.start_writer()
        for i in range(100):  # ten parts of one session and stream, in one flush
            rec.record("opra", [{"T": "q", "S": "X", "i": i}], T)
    assert rec.wait_idle(30.0)
    rec.stop_writer()
    assert rec.rows_recorded == 100 and len(list((tmp_path / "2026-11-30").glob("opra-*.jsonl.gz"))) == 10
    # windows of three parts (three encoders), each written as encoded: asked once a window, four in all (before: once
    # a part, ten, each a wait for the interpreter lock at a busy open)
    assert asked.count("free") == asked.count("lock") == 4
    rec.close()


def test_sealing_a_session_never_stops_the_writer(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    old = "2026-11-27"  # closed: the Friday before
    (tmp_path / old).mkdir(parents=True)
    tape.atomic_write(
        tmp_path / old / "opra-0001.jsonl.gz", tape_worker.compress('{"recv_ns":1,"stream":"opra","ev":{}}\n')
    )
    rec = TapeRecorder(tmp_path, free_bytes=lambda p: 10**12, flush_rows=1000, encoders=1)  # no flush on record
    hashing, done = threading.Event(), threading.Event()
    real_seal = rec._seal

    def slow_seal(session: str) -> dict[str, Any] | None:
        hashing.set()  # a real seal reads and hashes 150,000-250,000 parts: many minutes
        done.wait(30.0)
        return real_seal(session)

    monkeypatch.setattr(rec, "_seal", slow_seal)
    sealer = threading.Thread(target=rec.seal_due, args=(T,))
    sealer.start()
    try:
        assert hashing.wait(10.0)
        for i in range(10):  # today's rows, while the old session is being hashed
            rec.record("opra", [{"T": "q", "S": "X", "i": i}], T)
        flushed = threading.Thread(target=rec.flush)
        flushed.start()
        flushed.join(5.0)
        # before the fix: the seal held the writer's lock, and nothing was written until it ended (17 min on 12-17)
        assert not flushed.is_alive() and rec.rows_recorded == 10
    finally:
        done.set()
        sealer.join(30.0)
    assert (tmp_path / old / tape.MANIFEST).exists()


def test_a_session_this_recorder_holds_rows_of_is_not_sealed_over(tmp_path: Path) -> None:
    old = "2026-11-27"
    rec = TapeRecorder(tmp_path, free_bytes=lambda p: 10**12, flush_rows=10)
    (tmp_path / old).mkdir(parents=True)
    rec._held[(old, "opra")] = collections.deque([(tape_worker.compress("x\n"), 1)])
    assert rec._seal_unless_held(old) is None and not (tmp_path / old / tape.MANIFEST).exists()


def test_a_session_whose_rows_are_being_encoded_is_not_sealed_over(tmp_path: Path) -> None:
    """Rows the writer has taken from the buffer and not yet compressed are neither buffered nor held: a seal in that
    moment must still see them, or they would be written after it and counted late."""
    rec = TapeRecorder(tmp_path, free_bytes=lambda p: 10**12, flush_rows=1000)
    rec.record("opra", [{"T": "q", "n": i} for i in range(3)], T)
    session = tape.session_key(T)
    (tmp_path / session).mkdir(parents=True)
    seen: list[Any] = []
    real = rec._encode_window

    def encode(window: Any) -> bool:
        seen.append(rec._seal_unless_held(session))  # the archive job's seal, while the part is in flight
        return real(window)

    rec._encode_window = encode  # type: ignore[method-assign]
    assert rec.flush() == 3
    assert seen == [None] and rec.late_dropped == 0 and not (tmp_path / session / tape.MANIFEST).exists()


def test_the_writer_leaves_the_switch_interval_to_the_event_loop(tmp_path: Path) -> None:
    """A 1 ms switch interval let the writer drain faster under a saturated loop but raised the loop's own lag (p99 120
    ms against 20 ms through the `target` burst). The live quotes come first: starting the writer changes nothing."""
    import sys

    before = sys.getswitchinterval()
    rec = TapeRecorder(tmp_path, free_bytes=lambda p: 10**12)
    try:
        rec.start_writer()
        assert sys.getswitchinterval() == before
    finally:
        rec.close()
