"""Event-loop CPU (P2 loop lag): the per-message work left on the loop, and the work moved off it.

Each test here failed before the change it names. The output tests pin what did not change: the tape's lines, the
decoded events and the parsed quotes are the same values as before, byte for byte where they are bytes.
"""

from __future__ import annotations

import asyncio
import datetime as dt
import gzip
import json
import os
import threading
from pathlib import Path
from typing import Any

import httpx
import msgpack
import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from quantdesk_market_data import state as state_mod
from quantdesk_market_data import streams, tape
from quantdesk_market_data.api import make_app
from quantdesk_market_data.looplag import LoopLag
from quantdesk_market_data.models import quote_from, trade_from
from quantdesk_market_data.state import MarketState
from quantdesk_market_data.streams import MsgpackCodec, _plain, opra_client
from quantdesk_market_data.tape import TapeRecorder
from tests.helpers import KEY, SECRET, T0, FakeSocket, RecordingPages, ScriptedConnect, Sleeps, make_service, wait_until

T = dt.datetime(2026, 11, 30, 15, 0, tzinfo=dt.UTC)  # Monday 10:00 New York
OCC = "ROOTA261218C00200000"


def old_line(stream: str, recv: dt.datetime, ev: Any) -> str:
    """The tape line as the recorder wrote it before (encoded on the caller's thread)."""
    recv_ns = int(recv.timestamp() * 1_000_000_000)
    return json.dumps({"recv_ns": recv_ns, "stream": stream, "ev": ev}, separators=(",", ":"), default=str)


def old_decode(frame: bytes) -> list[dict[str, Any]]:
    """`MsgpackCodec.decode` as it was: every value walked by `_plain`."""
    out = _plain(msgpack.unpackb(frame, raw=False))
    return [out] if isinstance(out, dict) else [m for m in out if isinstance(m, dict)]


def part_text(folder: Path, stream: str) -> str:
    return "".join(gzip.decompress(p.read_bytes()).decode() for p in sorted(folder.glob(f"{stream}-*.jsonl.gz")))


def option_quote(i: int, t: msgpack.Timestamp | str) -> dict[str, Any]:
    return {
        "T": "q",
        "S": OCC,
        "t": t,
        "bx": "C",
        "bp": 1.0 + i / 100,
        "bs": 3,
        "ax": "C",
        "ap": 1.1,
        "as": 4,
        "c": "A",
    }


# ---- the tape: no encoding on the caller's thread, the same bytes from the writer ----
class Witness:
    """A value whose JSON form (`default=str`) records the thread that encoded it."""

    def __init__(self, seen: list[str]) -> None:
        self.seen = seen

    def __str__(self) -> str:
        self.seen.append(threading.current_thread().name)
        return "w"


def test_record_encodes_nothing_on_the_callers_thread_the_writer_does(tmp_path: Path) -> None:
    seen: list[str] = []
    r = TapeRecorder(tmp_path, flush_rows=2, free_bytes=lambda p: 10**12)
    r.start_writer()
    r.record("opra", [{"T": "q", "x": Witness(seen)}, {"T": "q", "x": Witness(seen)}], T)
    assert r.wait_idle(5.0)
    r.stop_writer()
    assert seen == ["tape-writer", "tape-writer"]  # before: both encoded on the caller's thread (the event loop)
    assert part_text(tmp_path / "2026-11-30", "opra").splitlines()[0].endswith(',"ev":{"T":"q","x":"w"}}')


_json = st.recursive(
    st.none() | st.booleans() | st.integers(-(2**63), 2**64 - 1) | st.floats() | st.text(),
    lambda kids: st.lists(kids, max_size=4) | st.dictionaries(st.text(max_size=8), kids, max_size=4),
    max_leaves=12,
)


@settings(max_examples=150, deadline=None)
@given(events=st.lists(st.dictionaries(st.text(max_size=6), _json, max_size=8), min_size=1, max_size=6))
def test_tape_lines_are_byte_identical_to_the_old_encoding(events: list[dict[str, Any]]) -> None:
    for stream in ("sip", "opra"):
        recv_ns = int(T.timestamp() * 1_000_000_000)
        assert tape.encode_lines(stream, recv_ns, events) == [old_line(stream, T, e) for e in events]


def test_a_written_part_is_byte_identical_to_the_old_one(tmp_path: Path) -> None:
    """The decompressed part (lines, order, gap rows, the final newline) is exactly the old recorder's text."""
    r = TapeRecorder(tmp_path, free_bytes=lambda p: 10**12)
    sip = [{"T": "q", "S": "SYMA", "bp": 91.95, "ap": 91.98, "c": ["R"], "t": "2026-11-30T15:00:00.670905508Z"}]
    opra = [option_quote(i, "2026-11-30T15:00:00.000000001Z") for i in range(3)] + [{"T": "t", "S": OCC, "p": 9.5}]
    r.gap("sip", "up", T)
    r.record("sip", sip, T)
    r.record("opra", opra, T + dt.timedelta(microseconds=1))
    r.gap("opra", "down:STREAM_CLOSED", T + dt.timedelta(seconds=2))
    r.flush()
    gap = {"recv_ns": int(T.timestamp() * 1e9), "stream": "sip", "ev": {"T": "gap", "event": "up"}}
    want_sip = [json.dumps(gap, separators=(",", ":"))] + [old_line("sip", T, e) for e in sip]
    t1 = T + dt.timedelta(microseconds=1)
    gap2 = {"recv_ns": int((T + dt.timedelta(seconds=2)).timestamp() * 1e9), "stream": "opra"}
    want_opra = [old_line("opra", t1, e) for e in opra] + [
        json.dumps({**gap2, "ev": {"T": "gap", "event": "down:STREAM_CLOSED"}}, separators=(",", ":"))
    ]
    folder = tmp_path / "2026-11-30"
    assert part_text(folder, "sip") == "\n".join(want_sip) + "\n"
    assert part_text(folder, "opra") == "\n".join(want_opra) + "\n"


def test_a_session_sealed_by_another_process_gets_no_part_after_its_manifest(tmp_path: Path) -> None:
    r = TapeRecorder(tmp_path, free_bytes=lambda p: 10**12)
    r.record("sip", [{"T": "q", "n": 1}], T)
    r.flush()
    r.record("sip", [{"T": "q", "n": 2}], T)  # buffered; then the archive job seals the session
    TapeRecorder(tmp_path, free_bytes=lambda p: 10**12).seal("2026-11-30")
    before = sorted(p.name for p in (tmp_path / "2026-11-30").iterdir())
    r.flush()
    assert sorted(p.name for p in (tmp_path / "2026-11-30").iterdir()) == before and r.late_dropped == 1


# ---- the option stream codec: no per-value walk in Python, the same values ----
def test_a_flat_option_frame_is_decoded_without_walking_every_value(monkeypatch: pytest.MonkeyPatch) -> None:
    calls = {"n": 0}
    real = streams._plain

    def counted(v: Any) -> Any:
        calls["n"] += 1
        return real(v)

    monkeypatch.setattr(streams, "_plain", counted)
    stamps = [msgpack.Timestamp.from_unix_nano(1_796_050_800_000_000_000 + i * 1_001) for i in range(10)]
    frame = bytes(msgpack.packb([option_quote(i, s) for i, s in enumerate(stamps)]))
    docs = MsgpackCodec().decode(frame)
    assert calls["n"] == 0  # before: one call per value (and per frame), about a hundred here
    assert [d["t"] for d in docs] == [real(s) for s in stamps]


_mp_leaf = (
    st.none()
    | st.booleans()
    | st.integers(-(2**63), 2**64 - 1)
    | st.floats(allow_nan=False)
    | st.text(max_size=8)
    | st.binary(max_size=8)
    | st.builds(msgpack.Timestamp, st.integers(0, 2**34 - 1), st.integers(0, 999_999_999))
    | st.builds(msgpack.ExtType, st.integers(1, 100), st.binary(max_size=4))
)
_mp = st.recursive(
    _mp_leaf,
    lambda kids: st.lists(kids, max_size=4) | st.dictionaries(st.text(max_size=4), kids, max_size=5),
    max_leaves=16,
)


@settings(max_examples=300, deadline=None)
@given(doc=_mp)
def test_option_frames_decode_to_the_same_values_as_before(doc: Any) -> None:
    frame = bytes(msgpack.packb(doc))
    try:
        want: Any = old_decode(frame)
    except TypeError as e:  # a frame that is no list or map of events fails the same way
        with pytest.raises(TypeError):
            MsgpackCodec().decode(frame)
        assert e
        return
    codec = MsgpackCodec()
    assert codec.decode(frame) == want and codec.decode(frame) == want  # and again, with the seconds cached


# ---- state: a quote is parsed when it is read, not per event ----
def test_a_quote_is_parsed_when_read_not_for_every_event(monkeypatch: pytest.MonkeyPatch) -> None:
    calls = {"n": 0}

    def counted(*a: Any, **k: Any) -> Any:
        calls["n"] += 1
        return quote_from(*a, **k)

    monkeypatch.setattr(state_mod, "quote_from", counted)
    s = MarketState()
    evs = [option_quote(i, "2026-11-30T15:00:00.000000001Z") for i in range(500)]
    stock = [{"T": "q", "S": "SYMA", "bp": 10.0, "ap": 10.5, "bs": 1, "as": 1, "t": "2026-11-30T15:00:00Z"}]
    for i in range(0, 500, 10):
        s.on_events("opra", evs[i : i + 10], T)
        s.on_events("sip", stock, T)
    assert calls["n"] == 0  # before: one parse per quote event (550 here)
    q = s.quote(OCC, "option")
    assert q == quote_from(OCC, evs[-1], "option", T) and calls["n"] == 1
    assert s.quote(OCC, "option") is q and calls["n"] == 1  # parsed once, then kept
    assert s.quote("SYMA", "stock") == quote_from("SYMA", stock[0], "stock", T) and s.quote("NONE", "stock") is None


def test_option_trades_are_kept_raw_and_read_parsed_stock_trades_still_feed_halts_at_once() -> None:
    s = MarketState()
    s.halts.on_subscription(True, True, T)
    tr = {"T": "t", "S": OCC, "t": "2026-11-30T15:00:00Z", "p": 9.5, "s": 1, "x": "N", "c": "S"}
    s.on_events("opra", [tr], T)
    assert s.option_trades[OCC] == trade_from(OCC, tr, "option", T)
    s.on_events("sip", [{"T": "t", "S": "SYMA", "p": 10.0, "s": 5, "c": ["@"], "t": "2026-11-30T15:00:00Z"}], T)
    assert s.halts.view("SYMA", T).state == "trading" and s.stock_trades["SYMA"].price == 10.0


# ---- a burst on the stream while the writer is stalled ----
async def test_a_burst_while_the_tape_writer_is_stalled_does_not_stall_the_event_loop(tmp_path: Path) -> None:
    """The stall (a slow disk) is the writer's alone. Before, a burst that took the buffer past the writer's
    high-water mark made the loop flush it, waiting on the stalled writer: every stream message waited too."""
    gate = threading.Event()

    def free(p: Path) -> int:
        if threading.current_thread().name == "tape-writer":
            gate.wait(5.0)
        return 10**12

    rec = TapeRecorder(tmp_path, flush_rows=50, max_pending_parts=2, free_bytes=free)
    rec.start_writer()
    st_ = MarketState(sink=rec)
    burst = [[option_quote(i * 10 + j, "2026-11-30T15:00:00Z") for j in range(10)] for i in range(100)]
    sock = FakeSocket(
        [[{"T": "success", "msg": "connected"}], [{"T": "success", "msg": "authenticated"}], *burst],
        codec=MsgpackCodec(),
    )
    c = opra_client(KEY, SECRET, st_, connect=ScriptedConnect([sock]), sleep=Sleeps(), now=lambda: T)
    lag = LoopLag(interval_s=0.01)
    lag_task = asyncio.create_task(lag.run())
    await asyncio.sleep(0.05)
    task = asyncio.create_task(c.run())
    threading.Timer(1.0, gate.set).start()
    try:
        await wait_until(lambda: not sock.script, tries=500)
        await asyncio.sleep(0.1)
    finally:
        await c.stop()
        await asyncio.wait_for(task, 5)
        lag_task.cancel()
    gate.set()
    assert rec.wait_idle(5.0) or rec.pending_rows() == 0
    rec.stop_writer()
    rec.flush()
    assert rec.inline_flushes == 0 and rec.behind >= 1
    assert lag.max_s < 0.5  # before: about a second, the writer's stall
    assert rec.rows_recorded == 1000 + 2  # every event and the stream's "up" and "down" rows: nothing lost


# ---- the arrival mark's fsync and the assets cache are off the loop ----
async def test_the_arrival_fsync_runs_off_the_event_loop(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    svc, _, _ = make_service(tmp_path)
    assert await svc.gate.probe()
    svc.state.halts.on_subscription(True, True, T0 - dt.timedelta(hours=8))
    synced: list[str] = []
    real = os.fsync

    def fsync(fd: int) -> None:
        synced.append(threading.current_thread().name)
        real(fd)

    monkeypatch.setattr(os, "fsync", fsync)
    c = httpx.AsyncClient(transport=httpx.ASGITransport(app=make_app(svc)), base_url="http://md")
    r = await c.post("/arrival", json={"intent_id": "qd-gap_hunter-20261130-0123456789abcdef", "symbol": "AAPL"})
    assert r.status_code == 200 and len(synced) == 1
    assert synced[0] != threading.current_thread().name  # before: on the loop's own thread
    assert (svc.settings.arrivals_root / "gap_hunter" / "2026-11-30.jsonl").read_text().count("\n") == 1


# ---- a disk that keeps failing (EIO, EROFS) ----
def test_a_persistent_write_error_backs_off_compresses_each_row_once_and_never_flushes_on_the_caller(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Before: every frame after the first EIO found the buffer full and re-compressed everything held, on the event
    loop (hundreds of inline flushes, the buffer growing until the container ran out of memory)."""
    import errno

    clock = {"t": 1000.0}
    compressed = {"rows": 0}
    real_compress = gzip.compress

    def counting(data: bytes, *a: Any, **k: Any) -> bytes:
        compressed["rows"] += data.count(b"\n")
        return real_compress(data, *a, **k)

    def broken(path: Path, data: bytes) -> None:
        raise OSError(errno.EIO, "I/O error")

    pages = RecordingPages()
    real_write = tape.atomic_write
    monkeypatch.setattr(gzip, "compress", counting)
    monkeypatch.setattr(tape, "atomic_write", broken)
    r = TapeRecorder(tmp_path, pages=pages, flush_rows=10, free_bytes=lambda p: 10**12, monotonic=lambda: clock["t"])
    r.start_writer()
    for i in range(200):  # 2,000 rows while every write fails
        r.record("opra", [{"T": "q", "n": i * 10 + j} for j in range(10)], T)
        r.wait_idle(5.0)
    assert r.inline_flushes == 0 and r.last_error == "OSError" and r.write_backoff
    assert compressed["rows"] == 2000  # each row compressed once (before: about 323 times the input)
    assert "md-tape-write" in pages.fired_keys()
    monkeypatch.setattr(tape, "atomic_write", real_write)
    clock["t"] += tape.WRITE_RETRY_MAX_S  # the retry time has come: the held parts are written, in order, once
    r.flush()
    r.stop_writer()
    rows = [json.loads(x)["ev"]["n"] for x in part_text(tmp_path / "2026-11-30", "opra").splitlines()]
    assert rows == list(range(2000)) and r.rows_recorded == 2000 and compressed["rows"] == 2000 and not r.write_backoff


def test_while_writes_fail_held_parts_are_bounded_new_rows_are_dropped_and_counted(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def broken(path: Path, data: bytes) -> None:
        raise OSError("EROFS")

    monkeypatch.setattr(tape, "atomic_write", broken)
    r = TapeRecorder(tmp_path, flush_rows=10, free_bytes=lambda p: 10**12, max_held_bytes=1, monotonic=lambda: 0.0)
    r.record("sip", [{"T": "q"}] * 10, T)  # the first part is held (and its write fails)
    r.record("sip", [{"T": "q"}] * 10, T)  # past the bound: dropped, counted
    assert r.held_rows() == 10 and r.write_dropped == 10 and r.pending_rows() == 0


def test_the_sealed_check_asks_the_disk_at_most_once_a_second_per_session(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = {"t": 50.0}
    asked: list[str] = []
    real = Path.exists

    def exists(self: Path) -> bool:
        if self.name == tape.MANIFEST:
            asked.append(self.parent.name)
        return real(self)

    monkeypatch.setattr(Path, "exists", exists)
    r = TapeRecorder(tmp_path, flush_rows=10**6, free_bytes=lambda p: 10**12, monotonic=lambda: clock["t"])
    for _ in range(1000):
        r.record("opra", [{"T": "q"}], T)
    assert asked == ["2026-11-30"]  # before: one stat per frame (1,000 here)
    clock["t"] += 1.0
    r.record("opra", [{"T": "q"}], T)
    assert asked == ["2026-11-30"] * 2 and r.pending_rows() == 1001
