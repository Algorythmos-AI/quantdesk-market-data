"""Event-loop CPU (P2 loop lag): the per-message work left on the loop, and the work moved off it.

Each test here failed before the change it names. The output tests pin what did not change: the tape's lines, the
decoded events and the parsed quotes are the same values as before, byte for byte where they are bytes.
"""

from __future__ import annotations

import asyncio
import datetime as dt
import fcntl
import gzip
import json
import os
import threading
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

import httpx
import msgpack
import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from quantdesk_market_data import state as state_mod
from quantdesk_market_data import streams, tape, tape_worker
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
        assert tape_worker.encode_lines(stream, recv_ns, events) == [old_line(stream, T, e) for e in events]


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


# ---- review fixes: stop during the backoff, drop visibility, cross-process holds, the byte bound, mutants ----
class Disk:
    """`atomic_write` that fails for parts while `broken`, and records what it wrote."""

    def __init__(self, real: Any) -> None:
        self.real, self.broken, self.parts_only = real, True, True
        self.after: Callable[[Path], None] | None = None
        self.written: list[str] = []

    def __call__(self, path: Path, data: bytes) -> None:
        if self.broken and (path.name.endswith(".jsonl.gz") or not self.parts_only):
            raise OSError(5, "I/O error")
        self.real(path, data)
        self.written.append(path.name)
        if self.after is not None:
            self.after(path)


@pytest.fixture
def disk(monkeypatch: pytest.MonkeyPatch) -> Disk:
    d = Disk(tape.atomic_write)
    monkeypatch.setattr(tape, "atomic_write", d)
    return d


def failing_recorder(root: Path, clock: dict[str, float], **kw: Any) -> TapeRecorder:
    kw.setdefault("flush_rows", 10)
    return TapeRecorder(root, free_bytes=lambda p: 10**12, monotonic=lambda: clock["t"], **kw)


def opra_rows(r: TapeRecorder, start: int, n: int, at: dt.datetime = T) -> None:
    r.record("opra", [{"T": "q", "n": i} for i in range(start, start + n)], at)


def test_close_during_the_write_backoff_writes_the_held_rows(tmp_path: Path, disk: Disk) -> None:
    clock = {"t": 0.0}
    r = failing_recorder(tmp_path, clock)
    opra_rows(r, 0, 10)  # compressed, the write fails: held, retry in 5 s
    assert r.write_backoff and r.held_rows() == 10
    disk.broken = False  # the disk answers again, but the retry time has not come
    r.close()  # before: the stop's flush returned during the backoff and the held rows were lost
    rows = [json.loads(x)["ev"]["n"] for x in part_text(tmp_path / "2026-11-30", "opra").splitlines()]
    assert rows == list(range(10)) and r.held_rows() == 0 and r.stop_dropped == 0


def test_close_counts_and_logs_held_rows_it_still_cannot_write(
    tmp_path: Path, disk: Disk, caplog: pytest.LogCaptureFixture
) -> None:
    clock = {"t": 0.0}
    r = failing_recorder(tmp_path, clock)
    opra_rows(r, 0, 10)
    r.close()
    assert r.stop_dropped == 10 and r.dropped_in("2026-11-30") == 10
    assert any(x.getMessage() == "tape rows lost at stop" for x in caplog.records)
    assert json.loads(tape.dropped_path(tmp_path, "2026-11-30").read_text()) == {"late": 0, "stop": 10, "write": 0}


async def test_the_service_stop_writes_rows_held_in_the_backoff(tmp_path: Path, disk: Disk) -> None:
    svc, _, _ = make_service(tmp_path)
    svc.recorder.record("sip", [{"T": "q", "n": i} for i in range(3)], T0)
    svc.recorder.flush()  # the write fails: held
    assert svc.recorder.held_rows() == 3 and svc.recorder.write_backoff
    disk.broken = False
    await svc.stop()
    assert len(part_text(svc.recorder.root / "2026-11-30", "sip").splitlines()) == 3


def test_dropped_rows_reach_the_manifest_and_p2_report_says_incomplete(tmp_path: Path, disk: Disk) -> None:
    from quantdesk_market_data.p2_report import _tape

    disk.broken = False
    r = TapeRecorder(tmp_path, free_bytes=lambda p: 10**12)
    opra_rows(r, 0, 5)
    r.flush()
    r._drop("2026-11-30", "write", 7)
    r.flush()  # the drop counts are written outside the session folder
    assert sorted(p.name for p in (tmp_path / "2026-11-30").iterdir()) == ["opra-0001.jsonl.gz"]
    lines = _tape(tmp_path, "2026-11-30")
    assert (
        "tape session=2026-11-30 dropped_late=0 dropped_write=7 dropped_stop=0 dropped_disk=0 dropped_backlog=0 complete=no"
        in lines
    )
    doc = r.seal("2026-11-30")
    assert doc is not None and doc["dropped_rows"] == {"late": 0, "stop": 0, "write": 7}
    assert any(x.endswith("complete=no") for x in _tape(tmp_path, "2026-11-30"))
    r2 = TapeRecorder(tmp_path / "b", free_bytes=lambda p: 10**12)
    opra_rows(r2, 0, 1)
    r2.flush()
    doc2 = r2.seal("2026-11-30") or {}
    assert doc2["dropped_rows"] == {}  # nothing dropped, and the manifest says so
    assert any(x.endswith("complete=yes") for x in _tape(tmp_path / "b", "2026-11-30"))


async def test_health_is_degraded_and_the_ledger_carries_drops_in_the_current_session(tmp_path: Path) -> None:
    from quantdesk_market_data.ledger import Ledger
    from quantdesk_market_data.p2_report import report

    svc, _, _ = make_service(tmp_path)
    assert await svc.gate.probe()
    tape_check = next(c for c in svc.health()["checks"] if c["name"] == "tape")
    assert tape_check["status"] == "ok"
    svc.recorder._drop("2026-11-30", "late", 2)  # T0 is in session 2026-11-30
    tape_check = next(c for c in svc.health()["checks"] if c["name"] == "tape")
    assert (tape_check["status"], tape_check["code"]) == ("degraded", "TAPE_ROWS_DROPPED")
    svc.recorder._drop("2026-11-29", "write", 1)  # another session's drop is that session's, not this one's
    svc.ledger = Ledger(tmp_path / "p2", now=lambda: T0)
    svc.heartbeat_doc()
    svc._on_heartbeat(True, "http_200")
    row = json.loads(next((tmp_path / "p2").glob("*.jsonl")).read_text().splitlines()[0])
    assert row["tape"]["late_dropped"] == 2 and row["tape"]["write_dropped"] == 1 and row["tape"]["held"] == 0
    text = "\n".join(report(tmp_path, dt.date(2026, 11, 30)))
    assert (
        "tape_drops held_rows_max=0 late_dropped=2 write_dropped=1 stop_dropped=0 disk_dropped=0 backlog_dropped=0 flag=DROPPED"
        in text
    )
    assert "ledger_drops max=0 flag=none" in text  # every row the ledger meant to write was written


async def test_rows_the_ledger_dropped_are_counted_in_the_next_heartbeat_and_flagged_in_the_report(
    tmp_path: Path,
) -> None:
    # a full ledger queue drops rows (never blocks the loop); the report must say records were lost, not undercount
    from quantdesk_market_data.ledger import Ledger
    from quantdesk_market_data.p2_report import report

    svc, _, _ = make_service(tmp_path)
    assert await svc.gate.probe()
    svc.ledger = Ledger(tmp_path / "p2", now=lambda: T0)
    svc.ledger._dropped_on = {
        dt.date(2026, 11, 30): 4,
        dt.date(2026, 11, 29): 9,
    }  # 4 today; yesterday's are not today's
    svc.heartbeat_doc()
    svc._on_heartbeat(True, "http_200")
    row = json.loads(next((tmp_path / "p2").glob("*.jsonl")).read_text().splitlines()[0])
    assert row["ldrop"] == 4
    assert "ledger_drops max=4 flag=LOST" in "\n".join(report(tmp_path, dt.date(2026, 11, 30)))


def test_the_archive_job_never_seals_a_session_another_process_holds_rows_for(tmp_path: Path, disk: Disk) -> None:
    clock = {"t": 0.0}
    svc_rec = failing_recorder(tmp_path, clock)
    opra_rows(svc_rec, 0, 10)  # the service holds a part it cannot write; it marks the session
    assert (tmp_path / "2026-11-30" / "opra.held").exists()
    disk.broken = False
    (tmp_path / "2026-11-30" / "sip-0001.jsonl.gz").write_bytes(gzip.compress(b"{}\n"))
    archive = TapeRecorder(tmp_path, free_bytes=lambda p: 10**12)  # another process: nothing held of its own
    after_close = tape.session_end("2026-11-30") + dt.timedelta(minutes=5)
    assert archive.seal_due(after_close, grace_s=120.0) == []  # before: sealed over the held rows
    clock["t"] += tape.WRITE_RETRY_MAX_S
    svc_rec.flush()  # the service writes the part and removes its mark
    assert not (tmp_path / "2026-11-30" / "opra.held").exists()
    assert archive.seal_due(after_close, grace_s=120.0) == ["2026-11-30"]
    assert any(
        p["file"] == "opra-0001.jsonl.gz"
        for p in json.loads((tmp_path / "2026-11-30" / tape.MANIFEST).read_text())["parts"]
    )


def test_a_stale_held_mark_does_not_keep_a_session_open(tmp_path: Path) -> None:
    folder = tmp_path / "2026-11-30"
    folder.mkdir()
    (folder / "sip-0001.jsonl.gz").write_bytes(gzip.compress(b"{}\n"))
    mark = folder / "opra.held"
    mark.write_text('{"rows":1}\n')
    old = mark.stat().st_mtime - tape.HELD_MARK_TTL_S - 1
    os.utime(mark, (old, old))  # the process that held the rows is gone
    after = tape.session_end("2026-11-30") + dt.timedelta(minutes=5)
    assert TapeRecorder(tmp_path, free_bytes=lambda p: 10**12).seal_due(after) == ["2026-11-30"]
    # a sealed folder holds only parts, the manifest and the degraded mark: the stale mark is removed
    assert not mark.exists() and tape.verify(folder) == []


def _age_marks(root: Path) -> None:
    for m in (root / "2026-11-30").glob("*.held"):
        old = m.stat().st_mtime - tape.HELD_MARK_TTL_S - 1
        os.utime(m, (old, old))


AFTER_CLOSE = tape.session_end("2026-11-30") + dt.timedelta(minutes=5)


def test_rows_held_by_a_process_that_died_are_counted_when_the_archive_seals(tmp_path: Path, disk: Disk) -> None:
    from quantdesk_market_data.p2_report import _tape

    clock = {"t": 0.0}
    r = failing_recorder(tmp_path, clock)
    opra_rows(r, 0, 10)  # the write fails: held, and the mark says so
    del r  # killed: close() never runs
    disk.broken = False
    _age_marks(tmp_path)
    sealer = TapeRecorder(tmp_path, free_bytes=lambda p: 10**12)
    assert sealer.seal_due(AFTER_CLOSE) == ["2026-11-30"]
    man = json.loads((tmp_path / "2026-11-30" / tape.MANIFEST).read_text())
    assert man["dropped_rows"] == {"stop": 10}
    assert any(x.endswith("complete=no") for x in _tape(tmp_path, "2026-11-30"))
    assert list((tmp_path / "2026-11-30").glob("*.held")) == []


def test_a_clean_close_counts_its_lost_rows_once(tmp_path: Path, disk: Disk) -> None:
    clock = {"t": 0.0}
    r = failing_recorder(tmp_path, clock)
    opra_rows(r, 0, 10)
    r.close()  # parts still fail; the dropped file is written; the mark is no longer needed
    assert list((tmp_path / "2026-11-30").glob("*.held")) == []
    disk.broken = False
    _age_marks(tmp_path)
    TapeRecorder(tmp_path, free_bytes=lambda p: 10**12).seal_due(AFTER_CLOSE)
    man = json.loads((tmp_path / "2026-11-30" / tape.MANIFEST).read_text())
    assert man["dropped_rows"] == {"late": 0, "stop": 10, "write": 0}


def test_a_close_that_cannot_record_its_loss_leaves_the_mark_to_count_it(tmp_path: Path, disk: Disk) -> None:
    clock = {"t": 0.0}
    r = failing_recorder(tmp_path, clock)
    opra_rows(r, 0, 10)  # mark written (only parts fail)
    disk.parts_only = False  # now nothing can be written: not the dropped file either
    r.close()
    assert not tape.dropped_path(tmp_path, "2026-11-30").exists()
    disk.broken = False
    _age_marks(tmp_path)
    TapeRecorder(tmp_path, free_bytes=lambda p: 10**12).seal_due(AFTER_CLOSE)
    man = json.loads((tmp_path / "2026-11-30" / tape.MANIFEST).read_text())
    assert man["dropped_rows"] == {"stop": 10}


def test_a_session_whose_loss_cannot_be_recorded_is_not_sealed(tmp_path: Path, disk: Disk) -> None:
    clock = {"t": 0.0}
    r = failing_recorder(tmp_path, clock)
    opra_rows(r, 0, 10)
    del r
    _age_marks(tmp_path)
    disk.parts_only = False  # the dropped file cannot be written
    assert TapeRecorder(tmp_path, free_bytes=lambda p: 10**12).seal_due(AFTER_CLOSE) == []
    assert not (tmp_path / "2026-11-30" / tape.MANIFEST).exists()


def test_a_restarted_process_adds_to_the_dropped_counts_of_the_session(tmp_path: Path, disk: Disk) -> None:
    for _ in range(2):  # two processes in one session, each stopped with 10 rows it could not write
        r = failing_recorder(tmp_path, {"t": 0.0})
        opra_rows(r, 0, 10)
        r.close()
    assert json.loads(tape.dropped_path(tmp_path, "2026-11-30").read_text()) == {"late": 0, "stop": 20, "write": 0}


def test_the_mark_counts_parts_held_in_the_backoff(tmp_path: Path, disk: Disk) -> None:
    clock = {"t": 0.0}
    r = failing_recorder(tmp_path, clock)
    opra_rows(r, 0, 10)  # failed write: the mark says 10
    opra_rows(r, 10, 10)  # in the backoff: compressed and held, not written
    assert r.held_rows() == 20
    assert json.loads((tmp_path / "2026-11-30" / "opra.held").read_text()) == {"rows": 20}


def test_a_live_holder_keeps_its_mark_fresh_past_the_ttl(tmp_path: Path, disk: Disk) -> None:
    clock = {"t": 0.0}
    r = failing_recorder(tmp_path, clock)
    opra_rows(r, 0, 10)
    _age_marks(tmp_path)  # 15 minutes with no new event (the 30 s tape loop still flushes)
    clock["t"] += tape.WRITE_RETRY_MAX_S
    r.flush()  # the retry fails again and rewrites the mark
    assert TapeRecorder(tmp_path, free_bytes=lambda p: 10**12).seal_due(AFTER_CLOSE) == []


def test_a_held_mark_from_the_future_is_stale(tmp_path: Path, disk: Disk) -> None:
    r = failing_recorder(tmp_path, {"t": 0.0})
    opra_rows(r, 0, 10)
    del r  # killed
    disk.broken = False
    mark = tmp_path / "2026-11-30" / "opra.held"
    ahead = mark.stat().st_mtime + 86_400  # a clock step, or a forged mark
    os.utime(mark, (ahead, ahead))
    assert TapeRecorder(tmp_path, free_bytes=lambda p: 10**12).seal_due(AFTER_CLOSE) == ["2026-11-30"]
    assert json.loads((tmp_path / "2026-11-30" / tape.MANIFEST).read_text())["dropped_rows"] == {"stop": 10}


def test_a_session_left_unsealed_by_a_live_hold_pages_once(tmp_path: Path, disk: Disk) -> None:
    r = failing_recorder(tmp_path, {"t": 0.0})
    opra_rows(r, 0, 10)  # held, with a fresh mark
    pages = RecordingPages()
    sealer = TapeRecorder(tmp_path, free_bytes=lambda p: 10**12, pages=pages)
    assert sealer.seal_due(AFTER_CLOSE) == [] and pages.fired == []  # just after the close: no page yet
    late = tape.session_end("2026-11-30") + dt.timedelta(seconds=15 + tape.UNSEALED_PAGE_S + 1)
    assert sealer.seal_due(late) == [] and sealer.seal_due(late) == []
    assert pages.fired_keys() == ["md-tape-unsealed-2026-11-30"]
    assert pages.fired[0][2].startswith("tape_session_unsealed")


def test_a_restarted_process_still_reports_the_sessions_drops(tmp_path: Path) -> None:
    (tmp_path / tape.DROPPED_DIR).mkdir()
    tape.dropped_path(tmp_path, "2026-11-30").write_text('{"late":2,"stop":0,"write":0}\n')
    r = TapeRecorder(tmp_path, free_bytes=lambda p: 10**12)  # a new process, nothing dropped yet
    r.refresh_drops(T)  # the service does this at start and on every tape-loop pass, off the loop
    assert r.dropped_in("2026-11-30") == 2 and r.dropped_in("2026-11-29") == 0


async def _tape_check(svc: Any) -> tuple[str, str | None]:
    c = httpx.AsyncClient(transport=httpx.ASGITransport(app=make_app(svc)), base_url="http://md")
    doc = (await c.get("/health")).json()
    check = next(x for x in doc["checks"] if x["name"] == "tape")
    return check["status"], check.get("code")


async def test_health_stays_degraded_across_a_restart(tmp_path: Path) -> None:
    svc, _, _ = make_service(tmp_path)
    root = svc.recorder.root
    (root / tape.DROPPED_DIR).mkdir(parents=True)
    tape.dropped_path(root, "2026-11-30").write_text('{"late":0,"stop":3,"write":0}\n')  # T0 is in 2026-11-30
    assert await svc.gate.probe()
    await svc.start()  # reads the dropped files off the loop
    try:
        assert await _tape_check(svc) == ("degraded", "TAPE_ROWS_DROPPED")
    finally:
        await svc.stop()


async def test_health_shows_drops_the_archive_counts_for_the_previous_unsealed_session(tmp_path: Path) -> None:
    svc, _, _ = make_service(tmp_path)
    root = svc.recorder.root
    assert await svc.gate.probe()
    assert await _tape_check(svc) == ("ok", None)
    (root / "2026-11-27").mkdir(parents=True)  # the previous session, past its close, held open by a hold
    tape.add_dropped(root, "2026-11-27", {"stop": 4})  # the archive counts a dead process's rows there
    await asyncio.to_thread(svc.recorder.refresh_drops, T0)  # the tape loop's pass
    assert await _tape_check(svc) == ("degraded", "TAPE_ROWS_DROPPED")
    TapeRecorder(root, free_bytes=lambda p: 10**12).seal("2026-11-27")  # once sealed it is the manifest's to say
    await asyncio.to_thread(svc.recorder.refresh_drops, T0)
    assert await _tape_check(svc) == ("ok", None)


def test_a_reading_never_lowers_a_sessions_drop_count(tmp_path: Path) -> None:
    r = TapeRecorder(tmp_path, free_bytes=lambda p: 10**12)
    r._drop("2026-11-30", "late", 5)
    r.flush()  # the file says 5, and so does the recorder
    tape.dropped_path(tmp_path, "2026-11-30").write_text('{"late":1}\n')  # an older total read back (a race)
    r.refresh_drops(T)
    assert r.dropped_in("2026-11-30") == 5


def test_two_processes_add_to_the_dropped_file_and_never_lose_counts(tmp_path: Path) -> None:
    a = TapeRecorder(tmp_path, free_bytes=lambda p: 10**12)  # the service
    b = TapeRecorder(tmp_path, free_bytes=lambda p: 10**12)  # another process (the archive job)
    a._drop("2026-11-30", "late", 1)
    a.flush()
    b._drop("2026-11-30", "stop", 2)
    b.flush()
    a._drop("2026-11-30", "late", 1)
    a.flush()  # before: a wrote its cached view and lost b's 2
    assert tape.read_dropped(tmp_path, "2026-11-30") == {"late": 2, "stop": 2, "write": 0}
    assert a.dropped_in("2026-11-30") == 4


def test_concurrent_writers_of_the_dropped_file_lose_nothing(tmp_path: Path) -> None:
    recs = [TapeRecorder(tmp_path, free_bytes=lambda p: 10**12) for _ in range(4)]

    def work(r: TapeRecorder) -> None:
        for _ in range(100):
            r._drop("2026-11-30", "write", 1)
            r._persist_dropped()

    threads = [threading.Thread(target=work, args=(r,)) for r in recs]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert tape.read_dropped(tmp_path, "2026-11-30")["write"] == 400


def test_seal_due_does_not_seal_a_session_this_recorder_holds_rows_for(tmp_path: Path, disk: Disk) -> None:
    clock = {"t": 0.0}
    r = failing_recorder(tmp_path, clock)
    opra_rows(r, 0, 10)
    disk.parts_only = False  # not even the mark can be written: only the recorder's own memory knows
    for m in (tmp_path / "2026-11-30").glob("*.held"):
        m.unlink()
    disk.broken = False
    after = tape.session_end("2026-11-30") + dt.timedelta(minutes=5)
    clock["t"] = 1.0  # still in the backoff
    assert r.seal_due(after) == [] and r.held_rows() == 10


def test_seal_due_seals_under_the_session_flock_never_the_writer_lock(tmp_path: Path) -> None:
    """A seal reads and hashes the whole session (17 minutes on 2026-12-17). Under the writer's lock it stopped the tape
    for that long; it now holds only the session's flock, which every part write of that session takes too."""
    r = TapeRecorder(tmp_path, free_bytes=lambda p: 10**12)
    opra_rows(r, 0, 1)
    r.flush()
    seen: list[tuple[bool, bool]] = []
    real = r._seal

    def seal(session: str) -> Any:
        other = os.open(tmp_path / tape.LOCK_DIR / f"{session}.lock", os.O_RDWR)
        try:  # the flock is held: a second open of the lock file cannot take it
            fcntl.flock(other, fcntl.LOCK_EX | fcntl.LOCK_NB)
            flocked = False
        except BlockingIOError:
            flocked = True
        finally:
            os.close(other)
        seen.append((r._io_lock.locked(), flocked))
        return real(session)

    r._seal = seal  # type: ignore[method-assign]
    assert r.seal_due(tape.session_end("2026-11-30") + dt.timedelta(minutes=5)) == ["2026-11-30"]
    assert seen == [(False, True)]


def test_a_seal_waits_for_the_held_parts_the_writer_is_writing(tmp_path: Path, disk: Disk) -> None:
    """The writer holds the session's flock from its manifest check to its last part: a seal (the archive job's, in
    another process or thread) that comes between two parts waits, and then has both in its manifest."""
    clock = {"t": 0.0}
    r = failing_recorder(tmp_path, clock)
    opra_rows(r, 0, 10)  # held part 1 (write failed)
    opra_rows(r, 10, 10)  # held part 2 (in the backoff: compressed and held, not written)
    assert r.held_rows() == 20
    disk.broken = False
    sealer = TapeRecorder(tmp_path, free_bytes=lambda p: 10**12)
    sealed: list[Any] = []
    thread: list[threading.Thread] = []

    def seal_after_first(path: Path) -> None:  # the archive job tries to seal between the first part and the second
        if path.name == "opra-0001.jsonl.gz":
            disk.after = None
            t = threading.Thread(target=lambda: sealed.append(sealer.seal("2026-11-30")))
            t.start()
            thread.append(t)
            t.join(0.3)
            assert t.is_alive()  # waiting on the flock

    disk.after = seal_after_first
    clock["t"] += tape.WRITE_RETRY_MAX_S
    r.flush()
    thread[0].join(5)
    names = [p.name for p in sorted((tmp_path / "2026-11-30").glob("*.jsonl.gz"))]
    assert names == ["opra-0001.jsonl.gz", "opra-0002.jsonl.gz"]
    assert sealed and sealed[0] is not None and [x["file"] for x in sealed[0]["parts"]] == names
    assert r.late_dropped == 0 and r.held_rows() == 0 and tape.verify(tmp_path / "2026-11-30") == []


def test_a_session_sealed_elsewhere_is_never_compressed(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    compressed: list[int] = []
    real = gzip.compress

    def counting(data: bytes, *a: Any, **k: Any) -> bytes:
        compressed.append(len(data))
        return real(data, *a, **k)

    monkeypatch.setattr(gzip, "compress", counting)
    r = TapeRecorder(tmp_path, free_bytes=lambda p: 10**12)
    opra_rows(r, 0, 3)
    (tmp_path / "2026-11-30").mkdir()
    TapeRecorder(tmp_path, free_bytes=lambda p: 10**12).seal("2026-11-30")  # the archive job, after the record
    r.flush()
    assert compressed == [] and r.late_dropped == 3


# ---- the memory bound is in bytes ----
def test_a_large_batch_is_written_as_parts_of_flush_rows_with_each_events_released(
    tmp_path: Path, disk: Disk, monkeypatch: pytest.MonkeyPatch
) -> None:
    disk.broken = False
    r = TapeRecorder(tmp_path, free_bytes=lambda p: 10**12, flush_rows=10)
    r._writer = object()  # type: ignore[assignment]  # a stalled writer: full buffers only wake it
    for i in range(35):  # one event per frame (a frame is never split across parts)
        opra_rows(r, i, 1)
    r._writer = None
    sizes: list[int] = []
    real = gzip.compress

    def counting(data: bytes, *a: Any, **k: Any) -> bytes:
        sizes.append(data.count(b"\n"))
        sizes.append(-r._inflight)  # what is still counted in flight once this part is encoded
        return real(data, *a, **k)

    monkeypatch.setattr(gzip, "compress", counting)
    assert r.flush() == 35
    # four parts (10, 10, 10, 5), and the in-flight count falls as each part is encoded
    assert sizes == [10, -35, 10, -25, 10, -15, 5, -5]
    parts = sorted((tmp_path / "2026-11-30").glob("opra-*.jsonl.gz"))
    assert [p.name for p in parts] == [f"opra-000{i}.jsonl.gz" for i in range(1, 5)]
    rows = [json.loads(x)["ev"]["n"] for p in parts for x in gzip.decompress(p.read_bytes()).splitlines()]
    assert rows == list(range(35))


def test_the_memory_bound_counts_buffered_in_flight_and_held_bytes(tmp_path: Path, disk: Disk) -> None:
    clock = {"t": 0.0}
    r = failing_recorder(tmp_path, clock, flush_rows=10**6, max_buffer_bytes=100 * tape.ROW_BYTES)
    opra_rows(r, 0, 40)
    assert r.buffer_bytes() == 40 * tape.ROW_BYTES
    r.flush()  # compressed, the write fails: held bytes only
    held = r.buffer_bytes()
    assert 0 < held < 40 * tape.ROW_BYTES and r.write_backoff
    opra_rows(r, 40, 100)  # takes the total past the bound while writes fail
    opra_rows(r, 140, 5)  # refused: counted, not buffered
    assert r.write_dropped == 5 and r.pending_rows() == 100 and r.dropped_in("2026-11-30") == 5


def test_a_stuck_writer_never_makes_the_caller_wait_at_the_byte_bound(tmp_path: Path) -> None:
    gate = threading.Event()

    def free(p: Path) -> int:
        if threading.current_thread().name == "tape-writer":
            gate.wait(5.0)
        return 10**12

    r = TapeRecorder(tmp_path, flush_rows=10, max_buffer_bytes=20 * tape.ROW_BYTES, free_bytes=free)
    r.start_writer()
    opra_rows(r, 0, 10)
    for _ in range(500):
        if r.pending_rows() == 0 and r.held_rows() == 10:
            break
        threading.Event().wait(0.01)
    opra_rows(r, 10, 10)
    assert r.inline_flushes == 0
    opra_rows(r, 20, 10)  # past the bound, and the writer holds the io lock (stuck in a write)
    opra_rows(r, 30, 10)
    assert r.inline_flushes == 0 and r.backlog_dropped == 10  # the caller never waits: counted, dropped
    gate.set()
    r.close()
    rows = [json.loads(x)["ev"]["n"] for x in part_text(tmp_path / "2026-11-30", "opra").splitlines()]
    assert rows == list(range(30))
    assert r.dropped_in("2026-11-30") == 10


def test_with_a_writer_the_caller_never_flushes_even_with_the_io_lock_free(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    r = TapeRecorder(tmp_path, flush_rows=10, max_buffer_bytes=20 * tape.ROW_BYTES, free_bytes=lambda p: 10**12)
    r._writer = object()  # type: ignore[assignment]  # woken, never runs; the io lock is free
    called: list[str] = []

    def no_flush(force: bool = False) -> int:
        called.append("flush")
        return 0

    monkeypatch.setattr(r, "_flush", no_flush)
    opra_rows(r, 0, 10)
    opra_rows(r, 10, 10)
    opra_rows(r, 20, 10)  # at the bound: the writer is woken, the frame is counted and dropped, the loop goes on
    assert called == [] and r.inline_flushes == 0 and r.backlog_dropped == 10 and r._wake.is_set()
    assert r.pending_rows() == 20
    r._writer = None


def test_a_buffered_row_is_charged_by_its_frame_size(tmp_path: Path) -> None:
    r = TapeRecorder(tmp_path, free_bytes=lambda p: 10**12)
    r.record("opra", [{"T": "q", "n": 1}], T, size=10)  # small: the per-row floor
    assert r.buffer_bytes() == tape.ROW_BYTES
    r.record("opra", [{"T": "q", "n": 2, "c": ["R"] * 5000}], T, size=20_000)  # one large event
    assert r.buffer_bytes() == tape.ROW_BYTES + tape.WIRE_FACTOR * 20_000


async def test_the_stream_passes_each_frames_size_to_the_tape(tmp_path: Path) -> None:
    seen: list[int] = []

    class Sink:
        def record(
            self, stream: str, events: list[dict[str, Any]], recv: Any, size: int = 0, frame: Any = None
        ) -> None:
            seen.append(size)

        def gap(self, stream: str, event: str, at: Any) -> None:
            pass

    st_ = MarketState(now=lambda: T0, sink=Sink())
    frame = json.dumps([{"T": "q", "S": "X", "bp": 1.0, "ap": 1.1, "t": "2026-11-30T15:00:00Z"}])
    st_.on_events("sip", json.loads(frame), T0, size=len(frame))
    assert seen == [len(frame)]


def test_rows_after_the_disk_low_latch_are_counted_and_the_session_is_not_complete(tmp_path: Path) -> None:
    from quantdesk_market_data.p2_report import _tape

    free = {"b": 0}
    r = TapeRecorder(tmp_path, free_bytes=lambda p: free["b"], flush_rows=10)
    opra_rows(r, 0, 10)  # the first write finds the disk low: latched, the 10 rows stay held
    assert r.stopped_for_disk
    opra_rows(r, 10, 5)
    r.gap("opra", "down:x", T)
    assert r.disk_dropped == 6 and r.dropped_in("2026-11-30") == 6
    free["b"] = 10**12
    r.close()  # the held 10 are written now
    doc = TapeRecorder(tmp_path, free_bytes=lambda p: 10**12).seal("2026-11-30")
    assert doc is not None and doc["dropped_rows"]["disk"] == 6
    assert any("dropped_disk=6" in x and x.endswith("complete=no") for x in _tape(tmp_path, "2026-11-30"))


def test_a_part_never_lands_after_the_manifest(tmp_path: Path) -> None:
    r = TapeRecorder(tmp_path, free_bytes=lambda p: 10**12)
    opra_rows(r, 0, 3)
    (tmp_path / "2026-11-30").mkdir()
    done = threading.Event()
    with tape.session_lock(tmp_path, "2026-11-30"):  # the archive, in another process, is sealing

        def write() -> None:
            r.flush()
            done.set()

        threading.Thread(target=write, daemon=True).start()
        assert not done.wait(0.3)  # the service waits: it cannot check and write while the seal runs
        (tmp_path / "2026-11-30" / tape.MANIFEST).write_text("{}")  # the seal lands
    assert done.wait(5.0)
    assert list((tmp_path / "2026-11-30").glob("*.jsonl.gz")) == [] and r.late_dropped == 3


def test_seal_waits_for_a_part_being_written(tmp_path: Path) -> None:
    (tmp_path / "2026-11-30").mkdir()
    done = threading.Event()
    sealer = TapeRecorder(tmp_path, free_bytes=lambda p: 10**12)
    with tape.session_lock(tmp_path, "2026-11-30"):  # the service is writing a part

        def seal() -> None:
            sealer.seal("2026-11-30")
            done.set()

        threading.Thread(target=seal, daemon=True).start()
        assert not done.wait(0.3)
    assert done.wait(5.0) and (tmp_path / "2026-11-30" / tape.MANIFEST).exists()


@pytest.mark.parametrize(("ahead", "sealed"), [(301.0, False), (850.0, False), (950.0, True)])
def test_a_mark_slightly_in_the_future_is_fresh_and_far_ahead_is_stale(
    tmp_path: Path, disk: Disk, ahead: float, sealed: bool
) -> None:
    r = failing_recorder(tmp_path, {"t": 0.0})
    opra_rows(r, 0, 10)
    disk.broken = False
    mark = tmp_path / "2026-11-30" / "opra.held"
    t = mark.stat().st_mtime + ahead  # an NTP step back of `ahead` seconds
    os.utime(mark, (t, t))
    out = TapeRecorder(tmp_path, free_bytes=lambda p: 10**12).seal_due(AFTER_CLOSE)
    assert out == (["2026-11-30"] if sealed else [])


def test_dropped_in_never_reads_the_disk(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    r = TapeRecorder(tmp_path, free_bytes=lambda p: 10**12)
    tape.add_dropped(tmp_path, "2026-11-30", {"stop": 4})
    monkeypatch.setattr(tape, "read_dropped", lambda *a: pytest.fail("read on the caller (the event loop)"))
    assert r.dropped_in("2026-11-30") == 0  # until the tape loop's pass reads it, off the loop


def test_p2_report_says_unknown_for_a_session_sealed_before_drops_were_counted(tmp_path: Path) -> None:
    from quantdesk_market_data.p2_report import _tape

    folder = tmp_path / "2026-11-30"
    folder.mkdir()
    (folder / "opra-0001.jsonl.gz").write_bytes(gzip.compress(b"{}\n"))
    doc = TapeRecorder(tmp_path, free_bytes=lambda p: 10**12).seal("2026-11-30")
    assert doc is not None
    old = {k: v for k, v in doc.items() if k != "dropped_rows"}  # a manifest from before this change
    (folder / tape.MANIFEST).write_text(json.dumps(old))
    assert any(x.endswith("complete=unknown") for x in _tape(tmp_path, "2026-11-30"))


def test_late_rows_after_the_seal_are_counted_and_p2_report_says_incomplete(tmp_path: Path) -> None:
    """The review's case: rows buffered, the archive seals, then the service flushes."""
    from quantdesk_market_data.p2_report import _tape

    svc = TapeRecorder(tmp_path, free_bytes=lambda p: 10**12, flush_rows=10)
    opra_rows(svc, 0, 5)  # buffered, not yet written
    (tmp_path / "2026-11-30").mkdir()
    other = TapeRecorder(tmp_path, free_bytes=lambda p: 10**12)
    opra_rows(other, 100, 3)
    other.flush()  # a part exists
    doc = TapeRecorder(tmp_path, free_bytes=lambda p: 10**12).seal("2026-11-30")
    assert doc is not None and doc["dropped_rows"] == {}
    svc.flush()
    assert svc.late_dropped == 5 and tape.read_dropped(tmp_path, "2026-11-30")["late"] == 5
    assert [p.name for p in (tmp_path / "2026-11-30").glob("*.jsonl.gz")] == ["opra-0001.jsonl.gz"]  # no new part
    line = next(x for x in _tape(tmp_path, "2026-11-30") if "complete=" in x)
    assert "dropped_late=5" in line and line.endswith("complete=no")


def test_a_low_disk_marks_the_held_rows_so_the_archive_does_not_seal_over_them(tmp_path: Path) -> None:
    r = TapeRecorder(tmp_path, free_bytes=lambda p: 0, flush_rows=10)
    opra_rows(r, 0, 10)  # latched: the 10 rows stay held
    assert r.stopped_for_disk and r.held_rows() == 10
    assert json.loads((tmp_path / "2026-11-30" / "opra.held").read_text()) == {"rows": 10}
    assert TapeRecorder(tmp_path, free_bytes=lambda p: 10**12).seal_due(AFTER_CLOSE) == []


def test_one_unreadable_dropped_file_does_not_stop_the_other_seals_or_the_page(tmp_path: Path) -> None:
    for s in ("2026-11-26", "2026-11-27"):
        (tmp_path / s).mkdir()
        (tmp_path / s / "opra-0001.jsonl.gz").write_bytes(gzip.compress(b"{}\n"))
    (tmp_path / tape.DROPPED_DIR / "2026-11-26.json").mkdir(parents=True)  # unreadable: a directory
    pages = RecordingPages()
    sealer = TapeRecorder(tmp_path, free_bytes=lambda p: 10**12, pages=pages)
    late = tape.session_end("2026-11-27") + dt.timedelta(hours=2)
    assert sealer.seal_due(late) == ["2026-11-27"]
    assert "md-tape-seal-failed-2026-11-26" in pages.fired_keys()
    assert "md-tape-unsealed-2026-11-26" in pages.fired_keys()


def test_a_session_latched_before_any_part_stops_counting_as_open_after_its_close(tmp_path: Path) -> None:
    """The disk latch is set before the first part: every row is counted `disk`, no folder exists, nothing to seal."""
    from quantdesk_market_data.p2_report import _tape

    r = TapeRecorder(tmp_path, free_bytes=lambda p: 10**12)
    r.stopped_for_disk = True  # latched (the previous day, say) and still set
    opra_rows(r, 0, 3)
    r.flush()  # writes the dropped file; there is no session folder
    assert not (tmp_path / "2026-11-30").exists()
    during = T + dt.timedelta(hours=1)
    r.refresh_drops(during)
    assert r.open_dropped("2026-11-30") == 3  # the session is not over: degraded
    nxt = TapeRecorder(tmp_path, free_bytes=lambda p: 10**12)  # the next day, after a restart
    nxt.refresh_drops(AFTER_CLOSE + dt.timedelta(days=1))
    assert nxt.open_dropped("2026-12-01") == 0  # nothing can be sealed: not held open for good
    assert nxt.seal_due(AFTER_CLOSE + dt.timedelta(days=1)) == []
    lines = _tape(tmp_path, "2026-11-30")  # the drops still show, from the dropped file
    assert any("dropped_disk=3" in x and x.endswith("complete=no") for x in lines)


def test_a_pruned_session_with_a_dropped_file_is_not_open(tmp_path: Path) -> None:
    tape.add_dropped(tmp_path, "2026-11-20", {"late": 2})  # its folder was pruned, the file stays
    r = TapeRecorder(tmp_path, free_bytes=lambda p: 10**12)
    r.refresh_drops(AFTER_CLOSE)
    assert r.open_dropped("2026-11-30") == 0


def test_sealed_sessions_are_not_read_again(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    r = TapeRecorder(tmp_path, free_bytes=lambda p: 10**12)
    for i in range(1, 8):
        s = f"2026-10-0{i}"
        (tmp_path / s).mkdir()
        r._drop(s, "late", 1)
    r.flush()  # the recorder now knows seven sessions
    for i in range(1, 8):
        (tmp_path / f"2026-10-0{i}" / tape.MANIFEST).write_text("{}")  # all sealed
    reads: list[str] = []
    real = tape.read_dropped

    def counting(root: Path, session: str) -> dict[str, int]:
        reads.append(session)
        return real(root, session)

    monkeypatch.setattr(tape, "read_dropped", counting)
    r.refresh_drops(AFTER_CLOSE)
    r.refresh_drops(AFTER_CLOSE)
    assert reads == []


# ---- mutants the review found alive ----
def test_in_the_backoff_a_full_buffer_past_the_bound_wakes_the_writer_and_is_never_flushed_by_the_caller(
    tmp_path: Path, disk: Disk, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = {"t": 0.0}
    r = failing_recorder(tmp_path, clock, max_buffer_bytes=10 * tape.ROW_BYTES)
    opra_rows(r, 0, 10)  # no writer yet: flushed here, the write fails, held
    assert r.write_backoff
    r.start_writer()
    callers: list[str] = []
    real = gzip.compress

    def naming(data: bytes, *a: Any, **k: Any) -> bytes:
        callers.append(threading.current_thread().name)
        return real(data, *a, **k)

    monkeypatch.setattr(gzip, "compress", naming)
    opra_rows(r, 10, 10)  # full, and past the bound once added: the writer is woken, the caller does not flush
    assert r.wait_idle(5.0)
    r.stop_writer()
    assert r.inline_flushes == 0 and callers == ["tape-writer"] and r.held_rows() == 20


@pytest.mark.parametrize(
    ("first", "second", "want"),
    [
        (
            dt.datetime(2026, 11, 30, 21, 59, 59, 999999, tzinfo=dt.UTC),
            dt.datetime(2026, 11, 30, 22, 0, tzinfo=dt.UTC),
            ["2026-11-30", "2026-12-01"],
        ),
        (
            dt.datetime(2026, 11, 30, 22, 0, tzinfo=dt.UTC),
            dt.datetime(2026, 11, 30, 21, 59, 59, tzinfo=dt.UTC),
            ["2026-12-01", "2026-11-30"],
        ),
    ],
)
def test_an_event_at_exactly_17_00_new_york_starts_the_next_session_with_the_key_cached(
    tmp_path: Path, first: dt.datetime, second: dt.datetime, want: list[str]
) -> None:
    r = TapeRecorder(tmp_path, free_bytes=lambda p: 10**12)
    r.record("sip", [{"T": "q", "n": 1}], first)
    r.record("sip", [{"T": "q", "n": 2}], second)
    r.flush()
    got = {json.loads(part_text(tmp_path / s, "sip"))["ev"]["n"]: s for s in want}
    assert [got[1], got[2]] == want


def test_the_write_retry_doubles_to_its_cap_and_resets_after_a_good_write(tmp_path: Path, disk: Disk) -> None:
    clock = {"t": 0.0}
    r = failing_recorder(tmp_path, clock)
    waits = []
    opra_rows(r, 0, 10)
    for _ in range(8):
        waits.append(r._retry_at - clock["t"])
        clock["t"] = r._retry_at
        r.flush()
    assert waits == [5.0, 10.0, 20.0, 40.0, 80.0, 160.0, 300.0, 300.0]
    disk.broken = False
    clock["t"] = r._retry_at
    r.flush()
    assert not r.write_backoff and r.held_rows() == 0
    disk.broken = True
    opra_rows(r, 10, 10)
    assert r._retry_at - clock["t"] == 5.0  # the count of failures in a row started again


async def _check(svc: Any, name: str) -> tuple[str, str | None]:
    c = httpx.AsyncClient(transport=httpx.ASGITransport(app=make_app(svc)), base_url="http://md")
    doc = (await c.get("/health")).json()
    check = next(x for x in doc["checks"] if x["name"] == name)
    return check["status"], check.get("code")


async def test_health_degrades_once_an_encoder_process_fails_in_the_session(tmp_path: Path) -> None:
    """A failing encoder costs no row, but its parts are encoded on a thread at a fraction of the capacity: /health
    says so (qd-md-live pages on degraded), for the session it failed in and while a process waits out its failure."""
    svc, _, _ = make_service(tmp_path)
    assert await svc.gate.probe()
    assert await _check(svc, "tape_encoders") == ("ok", None)
    svc.recorder.encoder_failed_sessions.add("2026-11-27")  # an earlier session: not this one
    assert await _check(svc, "tape_encoders") == ("ok", None)
    svc.recorder.encoder_failed_sessions.add("2026-11-30")  # T0 is in 2026-11-30
    assert await _check(svc, "tape_encoders") == ("degraded", "TAPE_ENCODER_FAILED")
    doc = svc.health()
    assert doc["status"] in ("degraded", "down")


async def test_health_degrades_while_an_encoder_process_waits_out_a_failure(tmp_path: Path) -> None:
    svc, _, _ = make_service(tmp_path)
    assert await svc.gate.probe()
    rec = svc.recorder
    rec.start_writer()
    try:
        assert await _check(svc, "tape_encoders") == ("ok", None)
        rec._encoders[-1]._failed_at = time.monotonic()  # failed just now: not to be started for a minute
        assert rec.encoders_down() == 1
        assert await _check(svc, "tape_encoders") == ("degraded", "TAPE_ENCODER_FAILED")
    finally:
        rec.close()


def test_a_restarted_process_adds_to_the_mark_a_dead_one_left_and_never_overwrites_it(
    tmp_path: Path, disk: Disk
) -> None:
    """The process that died held 70 rows (its mark says so). The next one holds 10 of its own in the same session:
    the mark must say 80, and once the 10 are written, 70 again with the dead mark's old time, so the seal counts
    the 70 (`stop`) as it would have."""
    folder = tmp_path / "2026-11-30"
    folder.mkdir()
    mark = folder / "opra.held"
    mark.write_text('{"rows":70}\n')
    old = mark.stat().st_mtime - tape.HELD_MARK_TTL_S - 1
    os.utime(mark, (old, old))
    clock = {"t": 0.0}
    rec = failing_recorder(tmp_path, clock)
    opra_rows(rec, 0, 10)  # held: the disk refuses
    assert json.loads(mark.read_text()) == {"rows": 80}
    disk.broken = False
    clock["t"] += tape.WRITE_RETRY_MAX_S
    rec.flush()  # its own 10 are written
    assert json.loads(mark.read_text()) == {"rows": 70} and mark.stat().st_mtime == pytest.approx(old)
    (folder / "sip-0001.jsonl.gz").write_bytes(gzip.compress(b"{}\n"))
    TapeRecorder(tmp_path, free_bytes=lambda p: 10**12).seal_due(AFTER_CLOSE, grace_s=120.0)
    assert tape.read_dropped(tmp_path, "2026-11-30")["stop"] == 70
