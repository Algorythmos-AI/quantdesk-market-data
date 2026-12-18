"""F1/F2: the tape's encoding and compression run in a process of their own, off the service's interpreter lock.

The loop keeps each frame as it came off the wire; the writer thread sends a part's frames to the encoder process and
writes the gzip part it gets back. The part bytes are the ones the writer thread made itself (the golden test in
`test_loop_cpu_frames.py` runs through the process). A failed, hung or dead process costs no row: the writer thread
encodes that part itself.
"""

from __future__ import annotations

import datetime as dt
import gzip
import json
import os
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Any

import msgpack
import pytest

from quantdesk_market_data import tape, tape_worker
from quantdesk_market_data.state import MarketState
from quantdesk_market_data.streams import JsonCodec, MsgpackCodec, opra_client, sip_client
from quantdesk_market_data.tape import TapeRecorder
from quantdesk_market_data.tape_worker import EncoderProcess, Frame
from tests.helpers import KEY, SECRET

T = dt.datetime(2026, 11, 30, 15, 0, tzinfo=dt.UTC)  # Monday 10:00 New York
SESSION = "2026-11-30"
TS = msgpack.Timestamp.from_unix_nano(1_796_050_800_000_000_123)


def opra_frame(i: int, n: int = 50) -> bytes:
    """An option frame shaped like OPRA's: n quotes, msgpack, with the timestamp extension."""
    evs = [
        {"T": "q", "S": f"ROOTA261218C{(i * n + j) % 997:08d}", "t": TS, "bx": "C", "bp": 1.25, "bs": 3, "ap": 1.3}
        for j in range(n)
    ]
    return bytes(msgpack.packb(evs))


def sip_frame(i: int) -> str:
    return json.dumps([{"T": "q", "S": "SYMA", "bp": 10.0 + i / 100, "ap": 10.02, "t": "2026-11-30T15:00:00Z"}])


def lines(root: Path) -> dict[str, list[str]]:
    out: dict[str, list[str]] = {}
    for p in sorted((root / SESSION).glob("*.jsonl.gz")):
        out.setdefault(p.name.split("-")[0], []).extend(gzip.decompress(p.read_bytes()).decode().splitlines())
    return out


def want_lines(frames: list[bytes]) -> list[str]:
    """The lines the writer thread made itself before this change: the loop's decode, then `encode_lines`."""
    codec, ns = MsgpackCodec(), int(T.timestamp() * 1_000_000_000)
    return [x for f in frames for x in tape_worker.encode_lines("opra", ns, codec.decode_raw(f))]


def recorder(root: Path, **kw: Any) -> tuple[TapeRecorder, Any]:
    kw.setdefault("encoders", 1)  # one process unless a test asks for more: its behaviour is what is pinned
    rec = TapeRecorder(root, free_bytes=lambda p: 10**12, **kw)
    rec.start_writer()
    client = opra_client(KEY, SECRET, MarketState(sink=rec, now=lambda: T), now=lambda: T)
    return rec, client


def test_each_stream_s_frames_go_to_the_codec_its_client_speaks() -> None:
    state = MarketState(now=lambda: T)
    assert isinstance(sip_client(KEY, SECRET, state).codec, JsonCodec)
    assert isinstance(opra_client(KEY, SECRET, state).codec, MsgpackCodec)
    assert tape_worker.FRAME_KINDS == {"sip": tape_worker.KIND_JSON, "opra": tape_worker.KIND_MSGPACK}


def test_with_the_writer_running_the_tape_keeps_the_frame_and_the_process_writes_the_same_lines(tmp_path: Path) -> None:
    rec, client = recorder(tmp_path, flush_rows=200)
    frames = [opra_frame(i) for i in range(20)]
    for f in frames:
        client._on_frame(f)
    assert rec.wait_idle(30.0)
    enc = rec._encoders[0]
    rec.close()
    assert enc is not None and enc.starts == 1 and rec.encoder_failures == 0 and not rec._encoders
    assert lines(tmp_path) == {"opra": want_lines(frames)}
    assert rec.rows_recorded == 1000 and not (tmp_path / "dropped").exists()


def test_a_sip_text_frame_and_a_gap_row_keep_their_order_and_bytes(tmp_path: Path) -> None:
    rec = TapeRecorder(tmp_path, free_bytes=lambda p: 10**12, encoders=1)
    rec.start_writer()
    state = MarketState(sink=rec, now=lambda: T)
    sip = sip_client(KEY, SECRET, state, now=lambda: T)
    state.on_up("sip")
    sip._on_frame(sip_frame(1))
    state.on_down("sip", "STREAM_CLOSED")  # a gap row between two frames: encoded by the writer thread, sent as lines
    sip._on_frame(sip_frame(2))
    enc = rec._encoders[0]
    rec.close()
    got = lines(tmp_path)["sip"]
    assert [json.loads(x)["ev"]["T"] for x in got] == ["gap", "q", "gap", "q"]  # up, a frame, down, a frame
    ns = int(T.timestamp() * 1_000_000_000)
    assert got[1] == tape_worker.encode_lines("sip", ns, JsonCodec().decode_raw(sip_frame(1)))[0]
    assert got[3] == tape_worker.encode_lines("sip", ns, JsonCodec().decode_raw(sip_frame(2)))[0]
    assert enc is not None and enc.starts == 1 and rec.encoder_failures == 0


def test_a_frame_is_charged_its_own_bytes_so_the_bound_holds_many_more_rows_before_dropping(tmp_path: Path) -> None:
    """F1, red first: on 12-09 the writer fell behind at the open and the close and the 256 MiB bound dropped 88M rows
    (`backlog`). The bound charged every buffered frame 8 times its wire size, because the decoded events were kept.
    The tape now keeps the frame itself: with the writer stalled, frames worth 8x their size more than the bound are
    all kept, and written once the writer runs again."""
    frames = [opra_frame(i) for i in range(40)]
    wire = sum(len(f) for f in frames)
    bound = 4 * wire  # under the old charge (8x the wire size) the bound is reached halfway; the frames' bytes fit
    rec, client = recorder(tmp_path, flush_rows=100, max_buffer_bytes=bound)
    with rec._io_lock:  # the writer is behind: it cannot flush while the frames arrive
        for f in frames:
            client._on_frame(f)
        assert rec.backlog_dropped == 0
    assert rec.wait_idle(30.0)
    rec.close()
    assert rec.backlog_dropped == 0 and rec.rows_recorded == 40 * 50
    assert lines(tmp_path) == {"opra": want_lines(frames)}


@pytest.mark.parametrize("encoders", [1, 2])
def test_the_bound_still_drops_and_counts_when_the_frames_bytes_pass_it(tmp_path: Path, encoders: int) -> None:
    frames = [opra_frame(i) for i in range(40)]
    bound = 10 * (len(frames[0]) + tape.FRAME_OVERHEAD)
    rec, client = recorder(tmp_path, flush_rows=10**6, max_buffer_bytes=bound, encoders=encoders)
    with rec._io_lock:
        for f in frames:
            client._on_frame(f)
        assert rec.backlog_dropped == 30 * 50  # ten frames fit; each later one is counted, never waited for
    rec.close()
    assert rec.rows_recorded == 10 * 50
    assert tape.read_dropped(tmp_path, SESSION) == {"backlog": 1500, "late": 0, "stop": 0, "write": 0}


def test_a_killed_encoder_process_costs_no_row_and_is_started_again(tmp_path: Path) -> None:
    rec, client = recorder(tmp_path, flush_rows=100)
    frames = [opra_frame(i) for i in range(12)]
    for f in frames[:4]:
        client._on_frame(f)
    assert rec.wait_idle(30.0)
    enc = rec._encoders[0]
    assert enc is not None and enc.pid is not None
    assert enc._proc is not None
    os.kill(enc.pid, signal.SIGKILL)
    enc._proc.wait(timeout=5.0)  # dead before the next part: that part, deterministically, finds it so
    enc._retry_after = 0.0  # start it again on the part after
    for f in frames[4:]:
        client._on_frame(f)
    assert rec.wait_idle(30.0)
    rec.close()
    assert rec.encoder_failures == 1 and enc.failures == 1 and enc.starts == 2
    assert lines(tmp_path) == {"opra": want_lines(frames)}  # every row, in order
    assert rec.rows_recorded == 600 and not (tmp_path / "dropped").exists()


def test_a_hung_encoder_process_is_killed_after_its_time_and_the_part_written_by_the_thread(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(tape_worker, "_spawn_args", lambda: [sys.executable, "-I", "-c", "import time; time.sleep(60)"])
    rec, client = recorder(tmp_path, flush_rows=100)
    assert rec._encoders
    rec._encoders[0]._timeout = 0.5
    frames = [opra_frame(i) for i in range(4)]
    for f in frames:
        client._on_frame(f)
    assert rec.wait_idle(30.0)
    assert (
        rec.encoder_failures == 1 and rec._encoders[0].pid is None and not rec._encoders[0].available
    )  # then it waits
    rec.close()
    assert lines(tmp_path) == {"opra": want_lines(frames)}


def test_a_process_that_answers_with_another_row_count_is_not_believed(tmp_path: Path) -> None:
    enc = EncoderProcess()
    frame = Frame(tape_worker.KIND_MSGPACK, opra_frame(0, n=3))
    ns = int(T.timestamp() * 1_000_000_000)
    try:
        assert gzip.decompress(enc.encode("opra", [(ns, frame, 3)], 3)).count(b"\n") == 3
        with pytest.raises(tape_worker.WorkerError):  # the frame holds 3 events, not 4: the process refuses it
            enc.encode("opra", [(ns, frame, 4)], 4)
        assert enc.failures == 1 and enc.pid is None
    finally:
        enc.stop()


def test_close_encodes_for_a_bounded_time_and_counts_the_rest_as_stopped(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(tape, "CLOSE_ENCODE_S", 0.0)
    rec, client = recorder(tmp_path, flush_rows=10**6)
    for i in range(5):
        client._on_frame(opra_frame(i))
    rec.close()
    assert rec.rows_recorded == 0 and rec.stop_dropped == 250
    assert tape.read_dropped(tmp_path, SESSION)["stop"] == 250


def test_the_encoder_process_exits_when_the_service_closes(tmp_path: Path) -> None:
    rec, client = recorder(tmp_path, flush_rows=10)
    client._on_frame(opra_frame(0))
    assert rec.wait_idle(30.0)
    enc = rec._encoders[0]
    assert enc is not None and enc._proc is not None
    proc = enc._proc
    rec.close()
    assert proc.poll() is not None and enc.pid is None


def test_the_loop_thread_never_encodes_a_frame(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The loop keeps the frame; neither it nor the writer thread encodes the frame's events (the process does)."""
    seen: list[str] = []
    real = tape_worker.encode_lines

    def spy(stream: str, recv_ns: int, events: Any) -> list[str]:
        seen.append(threading.current_thread().name)
        return real(stream, recv_ns, events)

    monkeypatch.setattr(tape_worker, "encode_lines", spy)
    rec, client = recorder(tmp_path, flush_rows=50)
    for i in range(4):
        client._on_frame(opra_frame(i))
    assert rec.wait_idle(30.0)
    enc = rec._encoders[0]
    rec.close()
    assert seen == [] and rec.rows_recorded == 200 and enc is not None and enc.starts == 1


def test_no_time_left_means_no_process_is_started_or_waited_for() -> None:
    enc = EncoderProcess()
    frame = Frame(tape_worker.KIND_MSGPACK, opra_frame(0, n=2))
    with pytest.raises(tape_worker.WorkerError):
        enc.encode("opra", [(0, frame, 2)], 2, timeout_s=0.0)
    assert enc.starts == 0 and enc.pid is None


def test_the_writer_s_flush_already_under_way_at_close_stops_encoding_at_the_deadline(tmp_path: Path) -> None:
    """`close()` sets its deadline before it waits for the writer, so the flush in progress keeps to it too."""
    rec, client = recorder(tmp_path, flush_rows=10**6)
    for i in range(4):
        client._on_frame(opra_frame(i))
    rec._close_by = rec._monotonic() - 1.0  # what close() sets, already passed: as if the writer were mid-flush
    rec.flush()
    assert rec.rows_recorded == 0 and rec.stop_dropped == 200
    rec._close_by = None
    rec.close()


def test_a_part_that_cannot_be_encoded_is_counted_and_the_rest_of_the_batch_is_written(tmp_path: Path) -> None:
    rec = TapeRecorder(tmp_path, flush_rows=1, free_bytes=lambda p: 10**12)  # no writer: the archive job's path
    bad: dict[Any, Any] = {b"bytes key": 1}  # json refuses a bytes key
    rec.record("sip", [bad], T)
    rec.record("sip", [{"T": "q", "S": "SYMA"}], T)
    rec.flush()
    assert rec.write_dropped == 1 and rec.rows_recorded == 1
    assert len(lines(tmp_path)["sip"]) == 1


@pytest.mark.parametrize("encoders", [1, 2])
def test_close_is_done_by_its_deadline_with_a_full_buffer_and_a_slow_encoder_and_counts_every_row(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, encoders: int
) -> None:
    """The stop grace runs from SIGTERM: `close(stop_by)` encodes until `CLOSE_WRITE_S` before it, writes until
    `CLOSE_REAP_S` before it, and every row is either written or counted (`stop`), on disk, by then."""
    monkeypatch.setattr(tape, "CLOSE_WRITE_S", 0.6)
    monkeypatch.setattr(tape, "CLOSE_REAP_S", 0.2)
    real = EncoderProcess.encode

    def slow(self: EncoderProcess, *a: Any, **kw: Any) -> bytes:
        time.sleep(0.2)
        return real(self, *a, **kw)

    monkeypatch.setattr(EncoderProcess, "encode", slow)
    rec, client = recorder(tmp_path, flush_rows=100, encoders=encoders)
    frames = [opra_frame(i) for i in range(80)]  # forty parts: eight (or four) seconds of encoding, more than the time
    with rec._io_lock:  # the writer is behind: everything is still buffered when the stop comes
        for f in frames:
            client._on_frame(f)
    t0 = time.monotonic()
    rec.close(stop_by=t0 + 2.0)
    assert time.monotonic() - t0 < 2.0 + 0.3
    # forty parts of 0.2 s cannot all be encoded in 2 s, so some rows are always `stop`; how many are written first
    # depends on the machine (on a disk with slow fsyncs, none): the next test pins that on its own clock
    assert rec.stop_dropped > 0
    assert rec.rows_recorded + rec.stop_dropped == 80 * 50  # nothing lost uncounted
    assert tape.read_dropped(tmp_path, SESSION)["stop"] == rec.stop_dropped
    assert len(lines(tmp_path).get("opra", [])) == rec.rows_recorded


def test_at_close_the_drops_and_the_held_marks_are_on_disk_before_any_part_is_written(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A SIGKILL while `close()` writes loses no row uncounted: the dropped file and the `.held` marks come first.

    The recorder's clock is the test's: each part takes 0.25 s to encode on it, so the outcome never depends on how
    fast the machine starts a process (on a slow CI runner the real-time version encoded nothing in time)."""
    clock = {"t": 0.0}
    seen: list[tuple[bool, bool]] = []
    real = TapeRecorder._write_held

    def look(self: TapeRecorder) -> int:
        if self._write_by is not None:
            mark = (tmp_path / SESSION / f"opra{tape.HELD_MARK_SUFFIX}").exists()
            seen.append((mark, tape.dropped_path(tmp_path, SESSION).exists()))
        return real(self)

    def slow(self: EncoderProcess, stream: str, items: Any, rows: int, timeout_s: float | None = None) -> bytes:
        assert timeout_s is not None and timeout_s > 0  # while closing, the part gets only what is left
        clock["t"] += 0.25
        body, got = tape_worker.encode_part(stream, items)
        assert got == rows
        return body

    monkeypatch.setattr(TapeRecorder, "_write_held", look)
    monkeypatch.setattr(tape, "CLOSE_WRITE_S", 0.5)  # encoding ends at 1.5 s
    monkeypatch.setattr(tape, "CLOSE_REAP_S", 0.25)  # writing at 1.75 s
    monkeypatch.setattr(EncoderProcess, "encode", slow)
    rec, client = recorder(tmp_path, flush_rows=100, monotonic=lambda: clock["t"])
    with rec._io_lock:
        for i in range(20):  # ten parts of 100 rows: six are encoded by 1.5 s and held, four are counted `stop`
            client._on_frame(opra_frame(i))
    rec.close(stop_by=2.0)
    assert seen and seen[0] == (True, True)  # the mark and the dropped file, before the first part was written
    assert (rec.rows_recorded, rec.stop_dropped) == (600, 400)
    assert tape.read_dropped(tmp_path, SESSION)["stop"] == 400 and len(lines(tmp_path)["opra"]) == 600


def test_the_encoder_process_gets_no_environment_of_the_service(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("QD_DATA_SECRET_KEY", "must-not-leak")
    show = "import os, sys; sys.stdout.write(','.join(sorted(os.environ)))"
    monkeypatch.setattr(tape_worker, "_spawn_args", lambda: [sys.executable, "-I", "-c", show])
    enc = EncoderProcess()
    proc = enc._start()
    assert proc.stdout is not None
    names = proc.stdout.read().decode().split(",")
    enc.stop()
    assert not any(n.startswith("QD_") for n in names) and set(names) <= {
        "PATH",
        "LANG",
        "LC_CTYPE",
        "__CF_USER_TEXT_ENCODING",
    }


def test_close_moves_the_deadline_of_a_part_already_in_flight(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(tape_worker, "_spawn_args", lambda: [sys.executable, "-I", "-c", "import time; time.sleep(60)"])
    enc = EncoderProcess()  # its own reply timeout is 30 s
    frame = Frame(tape_worker.KIND_MSGPACK, opra_frame(0, n=3))
    threading.Timer(0.3, lambda: setattr(enc, "cap_at", time.monotonic())).start()  # `close()` comes meanwhile
    t0 = time.monotonic()
    with pytest.raises(tape_worker.WorkerError):
        enc.encode("opra", [(0, frame, 3)], 3)
    assert time.monotonic() - t0 < 2.0 and enc.pid is None


def test_rows_the_writer_thread_cannot_decode_are_counted_not_lost(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    rec, client = recorder(tmp_path, flush_rows=100)
    assert rec._encoders
    rec._encoders[0]._failed_at = time.monotonic()  # the process waits out a failure: the thread encodes
    bad = opra_frame(1)
    real = tape_worker.frame_events
    monkeypatch.setattr(
        tape_worker, "frame_events", lambda f: (_ for _ in ()).throw(ValueError()) if f.data == bad else real(f)
    )
    for f in (opra_frame(0), bad, opra_frame(2)):
        client._on_frame(f)
    rec.close()
    assert rec.rows_recorded == 100 and rec.write_dropped == 50
    assert tape.read_dropped(tmp_path, SESSION)["write"] == 50


def test_a_dead_encoder_process_shows_down_at_once_but_only_its_next_part_touches_the_pipes() -> None:
    """`/health` reads `down` from the event loop while the writer thread may have a part in the pipes: it must not
    close them (a reused descriptor could get the request's bytes). The writer finds the death with its next part."""
    enc = EncoderProcess()
    proc = enc._start()

    def down() -> bool:  # read afresh each time (a property mypy would otherwise narrow)
        return enc.down

    assert not down()
    os.kill(proc.pid, signal.SIGKILL)
    proc.wait(timeout=5.0)
    assert down()  # seen from any thread ...
    assert (
        enc.pid == proc.pid and enc.failures == 0 and proc.stdin is not None and not proc.stdin.closed
    )  # ... untouched
    frame = Frame(tape_worker.KIND_MSGPACK, opra_frame(0, n=3))
    with pytest.raises(tape_worker.WorkerError):
        enc.encode("opra", [(0, frame, 3)], 3)  # the writer side: the pipe fails, counted, stopped
    after: tuple[int, int | None, bool, bool] = (enc.failures, enc.pid, proc.stdin.closed, down())
    assert after == (1, None, True, True)


def test_two_encoder_processes_share_a_flush_and_its_parts_are_written_in_the_order_their_rows_came(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """N=2: each flush encodes two parts at once. The first process waits for the second, so in every window the second finishes first; the
    parts are still written in order (part numbers follow the rows), and every row is there once."""
    rec, client = recorder(tmp_path, flush_rows=100, encoders=2)
    slow, fast = rec._encoders
    real = EncoderProcess.encode

    done: list[EncoderProcess] = []
    fast_done = threading.Event()

    def late(self: EncoderProcess, *a: Any, **kw: Any) -> bytes:
        if self is slow:  # the first part of each window waits until its partner's part is back: always finishes last
            assert fast_done.wait(10.0)
            fast_done.clear()
        body = real(self, *a, **kw)
        done.append(self)
        if self is fast:
            fast_done.set()
        return body

    monkeypatch.setattr(EncoderProcess, "encode", late)
    frames = [opra_frame(i) for i in range(20)]
    with rec._io_lock:  # one flush gets all ten parts: five windows of two
        for f in frames:
            client._on_frame(f)
    assert rec.wait_idle(30.0)
    rec.close()
    assert slow.starts == 1 and fast.starts == 1 and rec.encoder_failures == 0
    assert done == [fast, slow] * 5  # in every window the second part was done first
    assert lines(tmp_path) == {"opra": want_lines(frames)}
    names = sorted(p.name for p in (tmp_path / SESSION).glob("opra-*.jsonl.gz"))
    assert names == [f"opra-{n:04d}.jsonl.gz" for n in range(1, len(names) + 1)] and len(names) == 10
    assert rec.rows_recorded == 1000 and not (tmp_path / "dropped").exists()


def test_a_crash_of_the_second_encoder_with_a_part_in_flight_costs_no_row_and_keeps_the_order(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    rec, client = recorder(tmp_path, flush_rows=100, encoders=2)
    second = rec._encoders[1]
    real = EncoderProcess.encode
    killed: list[int] = []

    def crash(self: EncoderProcess, *a: Any, **kw: Any) -> bytes:
        if self is second and not killed:  # the part is handed over, then its process dies under it
            self._start()
            assert self.pid is not None
            killed.append(self.pid)
            os.kill(self.pid, signal.SIGKILL)
        return real(self, *a, **kw)

    monkeypatch.setattr(EncoderProcess, "encode", crash)
    frames = [opra_frame(i) for i in range(12)]
    with rec._io_lock:
        for f in frames:
            client._on_frame(f)
    assert rec.wait_idle(30.0)
    rec.close()
    assert killed and rec.encoder_failures == 1  # that part was encoded by the thread instead
    assert lines(tmp_path) == {"opra": want_lines(frames)}  # every row, in order
    assert rec.rows_recorded == 600 and not (tmp_path / "dropped").exists()


def test_a_part_that_cannot_be_encoded_in_a_window_of_two_is_counted_and_its_neighbour_written(
    tmp_path: Path,
) -> None:
    rec = TapeRecorder(tmp_path, flush_rows=1, free_bytes=lambda p: 10**12, encoders=2)
    rec.start_writer()
    bad: dict[Any, Any] = {"T": "q", b"bad": 1}  # json refuses a bytes key: this part only is lost
    with rec._io_lock:
        rec.record("opra", [{"T": "q", "S": "A"}], T)
        rec.record("opra", [bad], T)
        rec.record("opra", [{"T": "q", "S": "C"}], T)
    assert rec.wait_idle(30.0)
    rec.close()
    got = [json.loads(x)["ev"]["S"] for x in lines(tmp_path)["opra"]]
    assert got == ["A", "C"] and rec.rows_recorded == 2
    assert rec.write_dropped == 1 and tape.read_dropped(tmp_path, SESSION)["write"] == 1


def test_the_encoder_count_is_checked() -> None:
    for bad in (0, tape.MAX_ENCODERS + 1):
        with pytest.raises(ValueError):
            TapeRecorder(Path("/nonexistent"), encoders=bad)


def test_two_wedged_encoder_processes_stop_under_one_shared_deadline(monkeypatch: pytest.MonkeyPatch) -> None:
    """`close()` must fit the 30 s stop grace: processes that ignore EOF are waited for once, not once each."""
    hang = "import signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); time.sleep(60)"
    monkeypatch.setattr(tape_worker, "_spawn_args", lambda: [sys.executable, "-I", "-c", hang])
    encs = [EncoderProcess(), EncoderProcess()]
    procs = [e._start() for e in encs]
    t0 = time.monotonic()
    tape_worker.stop_all(encs, wait_s=1.0)
    assert time.monotonic() - t0 < 1.9  # one second, shared; 2 s would be one each
    assert all(p.poll() is not None for p in procs) and all(e.pid is None for e in encs)


def test_wedged_encoder_processes_are_all_killed_before_any_is_waited_for_after_the_kill(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Kill, wait, kill, wait would cost the post-kill wait once per process: past the 30 s grace with two."""
    hang = "import signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); time.sleep(60)"
    monkeypatch.setattr(tape_worker, "_spawn_args", lambda: [sys.executable, "-I", "-c", hang])
    encs = [EncoderProcess(), EncoderProcess()]
    procs = [e._start() for e in encs]
    calls: list[str] = []
    real_kill: Any = subprocess.Popen.kill  # unbound: the typeshed stub ties it to Popen[str]
    real_wait: Any = subprocess.Popen.wait

    def kill(self: subprocess.Popen[bytes]) -> None:
        calls.append("kill")
        real_kill(self)

    def wait(self: subprocess.Popen[bytes], timeout: float | None = None) -> int:
        calls.append("wait")
        return int(real_wait(self, timeout))

    monkeypatch.setattr(subprocess.Popen, "kill", kill)
    monkeypatch.setattr(subprocess.Popen, "wait", wait)
    t0 = time.monotonic()
    tape_worker.stop_all(encs, wait_s=0.5)
    assert time.monotonic() - t0 < 0.5 + tape_worker.KILL_WAIT_S + 0.4
    first_kill = calls.index("kill")
    assert calls[first_kill : first_kill + 2] == ["kill", "kill"]  # both killed before either is waited for
    assert all(p.returncode is not None for p in procs)


@pytest.mark.parametrize("how", ["fail", "stop"])
def test_an_encoder_process_is_reaped_and_its_stdout_closed_on_every_stop_path(how: str) -> None:
    enc = EncoderProcess()
    proc = enc._start()
    if how == "fail":
        enc._fail("test")  # the kill path: no wait for EOF
    else:
        enc.stop()  # the normal path: it exits on EOF
    assert proc.returncode is not None  # waited for: no zombie
    assert proc.stdout is not None and proc.stdout.closed
    assert proc.stdin is not None and proc.stdin.closed
