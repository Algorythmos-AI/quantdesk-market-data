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
import sys
import threading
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
    enc = rec._encoder
    rec.close()
    assert enc is not None and enc.starts == 1 and rec.encoder_failures == 0 and rec._encoder is None
    assert lines(tmp_path) == {"opra": want_lines(frames)}
    assert rec.rows_recorded == 1000 and not (tmp_path / "dropped").exists()


def test_a_sip_text_frame_and_a_gap_row_keep_their_order_and_bytes(tmp_path: Path) -> None:
    rec = TapeRecorder(tmp_path, free_bytes=lambda p: 10**12)
    rec.start_writer()
    state = MarketState(sink=rec, now=lambda: T)
    sip = sip_client(KEY, SECRET, state, now=lambda: T)
    state.on_up("sip")
    sip._on_frame(sip_frame(1))
    state.on_down("sip", "STREAM_CLOSED")  # a gap row between two frames: encoded by the writer thread, sent as lines
    sip._on_frame(sip_frame(2))
    enc = rec._encoder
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


def test_the_bound_still_drops_and_counts_when_the_frames_bytes_pass_it(tmp_path: Path) -> None:
    frames = [opra_frame(i) for i in range(40)]
    rec, client = recorder(tmp_path, flush_rows=10**6, max_buffer_bytes=10 * (len(frames[0]) + tape.FRAME_OVERHEAD))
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
    enc = rec._encoder
    assert enc is not None and enc.pid is not None
    os.kill(enc.pid, signal.SIGKILL)
    enc._retry_after = 0.0  # start it again on the next part
    for f in frames[4:]:
        client._on_frame(f)
    assert rec.wait_idle(30.0)
    rec.close()
    assert rec.encoder_failures >= 1 and enc.starts == 2
    assert lines(tmp_path) == {"opra": want_lines(frames)}  # every row, in order
    assert rec.rows_recorded == 600 and not (tmp_path / "dropped").exists()


def test_a_hung_encoder_process_is_killed_after_its_time_and_the_part_written_by_the_thread(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(tape_worker, "_spawn_args", lambda: [sys.executable, "-I", "-c", "import time; time.sleep(60)"])
    rec, client = recorder(tmp_path, flush_rows=100)
    assert rec._encoder is not None
    rec._encoder._timeout = 0.5
    frames = [opra_frame(i) for i in range(4)]
    for f in frames:
        client._on_frame(f)
    assert rec.wait_idle(30.0)
    assert rec.encoder_failures == 1 and rec._encoder.pid is None and not rec._encoder.available  # then it waits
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
    enc = rec._encoder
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
    enc = rec._encoder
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
