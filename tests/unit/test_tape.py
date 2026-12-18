"""The tape recorder, its manifest chain, and the write-once archive."""

from __future__ import annotations

import datetime as dt
import gzip
import hashlib
import json
import threading
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest

from quantdesk_market_data.archive import bucket_of, files_of, put_once, receipt_ok, upload, upload_all
from quantdesk_market_data.r2 import R2, sign
from quantdesk_market_data.tape import MANIFEST, TapeRecorder, session_end, session_key, verify
from tests.helpers import KEY, SECRET, RecordingPages

# Monday 2026-11-30 10:00 New York
T = dt.datetime(2026, 11, 30, 15, 0, tzinfo=dt.UTC)


def rec(root: Path, **kw: object) -> TapeRecorder:
    return TapeRecorder(root, free_bytes=lambda p: 10**12, **kw)  # type: ignore[arg-type]


def test_a_session_runs_from_17_00_new_york_to_the_next_17_00_across_dst() -> None:
    ny = dt.timezone(dt.timedelta(hours=-5))
    assert session_key(dt.datetime(2026, 11, 30, 16, 59, 59, tzinfo=ny)) == "2026-11-30"
    assert session_key(dt.datetime(2026, 11, 30, 17, 0, 0, tzinfo=ny)) == "2026-12-01"
    # the same wall-clock boundary in summer time (UTC-4)
    ny_summer = dt.timezone(dt.timedelta(hours=-4))
    assert session_key(dt.datetime(2026, 7, 15, 16, 59, tzinfo=ny_summer)) == "2026-07-15"
    assert session_key(dt.datetime(2026, 7, 15, 17, 0, tzinfo=ny_summer)) == "2026-07-16"
    assert session_end("2026-11-30") == dt.datetime(2026, 11, 30, 22, 0, tzinfo=dt.UTC)
    assert session_end("2026-07-15") == dt.datetime(2026, 7, 15, 21, 0, tzinfo=dt.UTC)


def test_events_are_written_as_complete_gzip_parts_with_the_raw_event_and_receive_time(tmp_path: Path) -> None:
    r = rec(tmp_path)
    ev = {"T": "q", "S": "AMD", "bp": 91.95, "ap": 91.98, "t": "2026-11-30T15:00:00.670905508Z"}
    r.record("sip", [ev, {"T": "t", "S": "AMD", "p": 91.96}], T)
    assert r.flush() == 2
    part = tmp_path / "2026-11-30" / "sip-0001.jsonl.gz"
    lines = [json.loads(x) for x in gzip.decompress(part.read_bytes()).decode().splitlines()]
    assert lines[0] == {"recv_ns": int(T.timestamp() * 1e9), "stream": "sip", "ev": ev}  # the event untouched
    r.record("sip", [ev], T)
    r.flush()
    assert (tmp_path / "2026-11-30" / "sip-0002.jsonl.gz").exists()  # a part is never rewritten


def test_a_restart_continues_at_the_next_free_part_number(tmp_path: Path) -> None:
    a = rec(tmp_path)
    a.record("opra", [{"T": "q", "n": 1}], T)
    a.flush()
    first = (tmp_path / "2026-11-30" / "opra-0001.jsonl.gz").read_bytes()
    b = rec(tmp_path)  # a new process after a restart
    b.record("opra", [{"T": "q", "n": 2}], T)
    b.flush()
    assert sorted(p.name for p in (tmp_path / "2026-11-30").glob("*.gz")) == [
        "opra-0001.jsonl.gz",
        "opra-0002.jsonl.gz",
    ]
    assert (tmp_path / "2026-11-30" / "opra-0001.jsonl.gz").read_bytes() == first  # the old part is untouched


def test_gaps_are_recorded_on_the_tape(tmp_path: Path) -> None:
    r = rec(tmp_path)
    r.gap("sip", "down:STREAM_406", T)
    r.flush()
    line = json.loads(gzip.decompress(next((tmp_path / "2026-11-30").glob("sip-*")).read_bytes()).decode())
    assert line["ev"] == {"T": "gap", "event": "down:STREAM_406"}


def test_the_buffer_flushes_itself_at_the_row_limit(tmp_path: Path) -> None:
    r = rec(tmp_path, flush_rows=3)
    r.record("sip", [{"T": "q"}] * 3, T)
    assert list((tmp_path / "2026-11-30").glob("sip-*"))


def test_seal_writes_a_manifest_last_chained_to_the_previous_one(tmp_path: Path) -> None:
    r = rec(tmp_path)
    r.record("sip", [{"T": "q", "S": "A"}], T)
    r.flush()
    m1 = r.seal("2026-11-30")
    assert m1 is not None and m1["previous_manifest_sha256"] is None and m1["rows"] == 1
    assert r.seal("2026-11-30") is None  # sealing twice changes nothing
    r.record("sip", [{"T": "q", "S": "B"}], T + dt.timedelta(days=1))
    r.flush()
    m2 = r.seal("2026-12-01")
    assert m2 is not None
    assert (
        m2["previous_manifest_sha256"] == hashlib.sha256((tmp_path / "2026-11-30" / MANIFEST).read_bytes()).hexdigest()
    )
    assert verify(tmp_path / "2026-11-30") == []


def test_verify_finds_a_tampered_missing_or_extra_part(tmp_path: Path) -> None:
    r = rec(tmp_path)
    r.record("sip", [{"T": "q"}], T)
    r.flush()
    r.seal("2026-11-30")
    d = tmp_path / "2026-11-30"
    (d / "sip-0001.jsonl.gz").write_bytes(gzip.compress(b"{}\n"))
    (d / "sip-0002.jsonl.gz").write_bytes(gzip.compress(b"{}\n"))
    assert verify(d) == ["sip-0001.jsonl.gz: sha256 differs", "sip-0002.jsonl.gz: not in the manifest"]
    (d / "sip-0001.jsonl.gz").unlink()
    assert "sip-0001.jsonl.gz: missing" in verify(d)


def test_an_event_for_a_sealed_session_is_dropped_and_counted_never_added(tmp_path: Path) -> None:
    r = rec(tmp_path)
    r.record("sip", [{"T": "q"}], T)
    r.flush()
    r.seal("2026-11-30")
    before = sorted(p.name for p in (tmp_path / "2026-11-30").iterdir())
    r.record("sip", [{"T": "q"}], T)
    r.flush()
    assert r.late_dropped == 1 and sorted(p.name for p in (tmp_path / "2026-11-30").iterdir()) == before


def test_seal_due_waits_for_the_close_plus_grace(tmp_path: Path) -> None:
    r = rec(tmp_path)
    r.record("sip", [{"T": "q"}], T)
    close = session_end("2026-11-30")
    assert r.seal_due(close + dt.timedelta(seconds=5)) == []
    assert r.seal_due(close + dt.timedelta(seconds=16)) == ["2026-11-30"]
    assert (tmp_path / "chain-head.json").exists()


def test_low_disk_stops_recording_and_pages(tmp_path: Path) -> None:
    pages = RecordingPages()
    r = TapeRecorder(tmp_path, pages=pages, min_free_bytes=1000, free_bytes=lambda p: 10)
    r.record("sip", [{"T": "q"}], T)
    assert r.flush() == 0 and r.stopped_for_disk and "md-tape-disk" in pages.fired_keys()
    r.record("sip", [{"T": "q"}], T)
    assert r._buf == {}


def test_the_disk_latch_clears_itself_once_a_minute_check_finds_space_back_with_a_margin(tmp_path: Path) -> None:
    from quantdesk_market_data.tape import DISK_CLEAR_MARGIN_BYTES, DISK_RECHECK_S, read_dropped
    from tests.helpers import Clock

    pages, clock, free = RecordingPages(), Clock(), [10]
    r = TapeRecorder(tmp_path, pages=pages, min_free_bytes=1000, free_bytes=lambda p: free[0], monotonic=clock)

    def latched() -> bool:
        return r.stopped_for_disk

    r.record("sip", [{"T": "q", "n": 1}], T)
    assert r.flush() == 0 and latched()  # the row is held, compressed, until the disk has room
    r.record("sip", [{"T": "q", "n": 2}], T)  # refused while latched
    free[0] = 1000 + DISK_CLEAR_MARGIN_BYTES - 1  # above the minimum, not above the margin: still latched
    clock.advance(DISK_RECHECK_S + 1)
    assert r.flush() == 1 and latched()  # the held row lands (the minimum is met); new rows stay refused
    free[0] = 10**12  # a prune freed space
    clock.advance(DISK_RECHECK_S - 1)
    assert r.flush() == 0 and latched()  # asked at most once a minute
    clock.advance(2)
    assert r.flush() == 0 and not latched()  # cleared
    assert "md-tape-disk" in [k for k, _, _ in pages.resolved]
    r.record("sip", [{"T": "q", "n": 3}], T)
    assert r.flush() == 1 and r.rows_recorded == 2
    assert r.disk_dropped == 1 and read_dropped(tmp_path, "2026-11-30")["disk"] == 1  # the refused row stays counted


def _pruned(root: Path, session: str, state: str) -> None:
    """What a prune leaves: its record (written before the folder leaves the root), and no folder in the root."""
    import shutil

    (root / "receipts").mkdir(exist_ok=True)
    (root / "receipts" / f"{session}.pruned.json").write_text(json.dumps({"session": session, "state": state}))
    shutil.rmtree(root / session)


@pytest.mark.parametrize("state", ["pruning", "pruned"])
def test_rows_for_a_pruned_session_never_recreate_its_folder_and_are_counted_late(tmp_path: Path, state: str) -> None:
    from quantdesk_market_data.tape import read_dropped

    r = rec(tmp_path)
    r.record("sip", [{"T": "q"}], T)
    r.flush()
    assert r.seal("2026-11-30") is not None
    _pruned(tmp_path, "2026-11-30", state)
    w = rec(tmp_path)  # another process, which never saw the session sealed
    w.record("sip", [{"T": "q", "n": 2}], T)
    assert w.flush() == 0 and not (tmp_path / "2026-11-30").exists()
    assert w.late_dropped == 1 and read_dropped(tmp_path, "2026-11-30")["late"] == 1


def test_rows_held_on_a_low_disk_for_a_session_pruned_meanwhile_never_recreate_its_folder(tmp_path: Path) -> None:
    from quantdesk_market_data.tape import read_dropped

    free = [10**12]
    r = TapeRecorder(tmp_path, min_free_bytes=1000, free_bytes=lambda p: free[0])
    r.record("sip", [{"T": "q"}], T)
    r.flush()
    assert r.seal("2026-11-30") is not None
    w = TapeRecorder(tmp_path, min_free_bytes=1000, free_bytes=lambda p: free[0])
    free[0] = 10
    (tmp_path / "2026-11-30" / MANIFEST).unlink()  # the row is compressed and held while the folder is unsealed
    w.record("sip", [{"T": "q", "n": 2}], T)
    w.flush()
    assert w.held_rows() == 1
    (tmp_path / "2026-11-30" / "sip.held").unlink()
    _pruned(tmp_path, "2026-11-30", "pruned")
    w.flush()  # the disk is still low: no `.held` mark may bring the folder back
    assert not (tmp_path / "2026-11-30").exists()
    free[0] = 10**12
    w.stopped_for_disk = False
    assert w.flush() == 0 and not (tmp_path / "2026-11-30").exists()
    assert w.late_dropped == 1 and read_dropped(tmp_path, "2026-11-30")["late"] == 1


# ---- the writer thread (P2 defect 4: a full buffer was gzipped, listed and fsynced on the event loop) ----
def read_parts(folder: Path, stream: str) -> list[list[dict[str, Any]]]:
    parts = sorted(folder.glob(f"{stream}-*.jsonl.gz"), key=lambda p: int(p.name.split("-")[1].split(".")[0]))
    return [[json.loads(x) for x in gzip.decompress(p.read_bytes()).decode().splitlines()] for p in parts]


def test_with_the_writer_a_full_buffer_is_written_on_the_writer_thread_not_the_callers(tmp_path: Path) -> None:
    threads: list[str] = []

    def free(p: Path) -> int:
        threads.append(threading.current_thread().name)
        return 10**12

    r = TapeRecorder(tmp_path, flush_rows=3, free_bytes=free)
    r.start_writer()
    r.start_writer()  # idempotent
    r.record("sip", [{"T": "q", "n": i} for i in range(3)], T)
    assert r.wait_idle(5.0)
    assert threads == ["tape-writer"] and r.writer_flushes == 1 and r.inline_flushes == 0
    assert [row["ev"]["n"] for row in read_parts(tmp_path / "2026-11-30", "sip")[0]] == [0, 1, 2]
    r.record("sip", [{"T": "q", "n": 3}], T)  # below the limit: nothing is written until a flush
    r.stop_writer()
    assert not r.wait_idle(0.01) and len(read_parts(tmp_path / "2026-11-30", "sip")) == 1
    assert r.flush() == 1 and r.rows_recorded == 4  # the caller flushes what the stopped writer left, as before


def test_rows_keep_their_order_within_a_feed_across_writer_flushes(tmp_path: Path) -> None:
    r = TapeRecorder(tmp_path, flush_rows=5, max_pending_parts=1000, free_bytes=lambda p: 10**12)
    r.start_writer()
    i, sizes = 0, [1, 7, 2, 5, 3, 6, 4]
    while i < 600:
        k = sizes[i % len(sizes)]
        r.record("sip", [{"T": "q", "n": j} for j in range(i, i + k)], T)
        r.record("opra", [{"T": "q", "n": -j} for j in range(i, i + k)], T)
        i += k
    assert r.wait_idle(5.0)
    r.stop_writer()
    r.flush()
    for stream, sgn in (("sip", 1), ("opra", -1)):
        rows = [row["ev"]["n"] for part in read_parts(tmp_path / "2026-11-30", stream) for row in part]
        assert rows == [sgn * j for j in range(i)]  # every row once, in arrival order, across every part
    assert r.rows_recorded == 2 * i and r.inline_flushes == 0


def test_a_writer_behind_its_mark_is_only_woken_and_past_the_bound_the_caller_never_waits(tmp_path: Path) -> None:
    """Loop CPU: a writer past its high-water mark used to make the event loop gzip the whole backlog. Now the caller
    only wakes it (counted in `behind`) up to the memory bound; beyond that, with the writer inside a write (holding the
    io lock), the caller does not wait for it: the rows are dropped and counted (`backlog`)."""
    gate = threading.Event()
    flushers: list[str] = []

    def free(p: Path) -> int:
        flushers.append(threading.current_thread().name)
        if threading.current_thread().name == "tape-writer":
            gate.wait(5.0)  # the writer's first flush is slow (a slow disk)
        return 10**12

    pages = RecordingPages()
    r = TapeRecorder(
        tmp_path, pages=pages, flush_rows=3, max_pending_parts=2, max_buffer_bytes=9 * 1024, free_bytes=free
    )
    r.start_writer()
    r.record("sip", [{"T": "q", "n": i} for i in range(3)], T)  # the writer takes these and stalls
    for _ in range(500):
        if r.pending_rows() == 0 and flushers:
            break
        threading.Event().wait(0.01)
    r.record("sip", [{"T": "q", "n": i} for i in range(3, 6)], T)  # pending 3: wakes the writer again
    r.record("sip", [{"T": "q", "n": i} for i in range(6, 9)], T)  # pending 6 = the mark: still only woken
    assert r.inline_flushes == 0 and r.behind == 1 and flushers == ["tape-writer"]
    r.record("sip", [{"T": "q", "n": i} for i in range(9, 12)], T)  # pending 9 = the memory bound: still taken
    r.record("sip", [{"T": "q", "n": i} for i in range(12, 15)], T)  # past the bound, and the writer is stuck
    assert r.inline_flushes == 0 and r.backlog_dropped == 3
    gate.set()
    assert r.wait_idle(5.0)
    r.stop_writer()
    r.flush()
    rows = [row["ev"]["n"] for part in read_parts(tmp_path / "2026-11-30", "sip") for row in part]
    assert rows == list(range(12)) and r.rows_recorded == 12  # in order; the 3 refused are counted, not lost unseen
    assert r.dropped_in("2026-11-30") == 3
    # each refused row is counted, not paged; the one page is the headroom's, sent once the buffer passed half its bound
    assert pages.fired_keys() == ["md-tape-headroom"]


def test_the_part_number_is_listed_once_per_session_and_stream_then_cached(tmp_path: Path) -> None:
    r = rec(tmp_path)
    listings = {"n": 0}
    real = r._next_part

    def counted(folder: Path, stream: str) -> int:
        listings["n"] += 1
        return real(folder, stream)

    r._next_part = counted  # type: ignore[method-assign]
    for i in range(3):
        r.record("sip", [{"T": "q", "n": i}], T)
        r.flush()
    assert listings["n"] == 1 and len(read_parts(tmp_path / "2026-11-30", "sip")) == 3
    other = tmp_path / "2026-11-30" / "sip-0004.jsonl.gz"  # another writer took the cached number
    other.write_bytes(gzip.compress(b'{"x":1}\n'))
    r.record("sip", [{"T": "q", "n": 3}], T)
    r.flush()
    assert listings["n"] == 2 and other.read_bytes() == gzip.compress(b'{"x":1}\n')  # re-listed, never overwritten
    assert (tmp_path / "2026-11-30" / "sip-0005.jsonl.gz").exists()
    r.record("opra", [{"T": "q"}], T)
    r.flush()
    assert listings["n"] == 3  # each stream lists its own numbers once


def test_a_failure_other_than_an_oserror_does_not_end_the_writer_thread(tmp_path: Path) -> None:
    calls = {"n": 0}

    def free(p: Path) -> int:
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("a bug in the flush")
        return 10**12

    r = TapeRecorder(tmp_path, flush_rows=2, free_bytes=free)
    r.start_writer()
    r.record("sip", [{"T": "q", "n": 0}, {"T": "q", "n": 1}], T)
    assert r.wait_idle(5.0) and r.writer_errors == 1 and r.writer_flushes == 1
    r.record("sip", [{"T": "q", "n": 2}, {"T": "q", "n": 3}], T)  # the next full buffer is still written by the writer
    assert r.wait_idle(5.0) and r.writer_flushes == 2 and r.writer_errors == 1
    rows = [row["ev"]["n"] for part in read_parts(tmp_path / "2026-11-30", "sip") for row in part]
    # the failed flush's part was already compressed and held: the next flush writes it first, so nothing is lost
    assert rows == [0, 1, 2, 3] and r.rows_recorded == 4
    r.stop_writer()


def test_seal_is_unchanged_with_the_writer_running(tmp_path: Path) -> None:
    r = TapeRecorder(tmp_path, flush_rows=4, free_bytes=lambda p: 10**12)
    r.start_writer()
    for i in range(0, 8, 4):
        r.record("sip", [{"T": "q", "n": j} for j in range(i, i + 4)], T)  # two writer flushes
        assert r.wait_idle(5.0)
    r.record("sip", [{"T": "q", "n": 8}], T)  # a remainder below the limit
    r.record("opra", [{"T": "q", "n": 9}], T)
    close = session_end("2026-11-30")
    assert r.seal_due(close + dt.timedelta(seconds=16)) == ["2026-11-30"]  # flushes the remainder, then seals
    man = json.loads((tmp_path / "2026-11-30" / MANIFEST).read_text())
    assert man["rows"] == 10 == r.rows_recorded and [p["file"] for p in man["parts"]] == [
        "opra-0001.jsonl.gz",
        "sip-0001.jsonl.gz",
        "sip-0002.jsonl.gz",
        "sip-0003.jsonl.gz",
    ]
    assert verify(tmp_path / "2026-11-30") == []
    r.record("sip", [{"T": "q", "n": 10}] * 4, T)  # a full buffer for the sealed session: dropped and counted
    assert r.late_dropped == 4 and r.pending_rows() == 0
    r.stop_writer()
    assert verify(tmp_path / "2026-11-30") == [] and r.rows_recorded == 10


# ---- archive ----
@dataclass
class Reply:
    status: int
    body: bytes = b""
    etag: str | None = None
    size: int | None = None


class MemoryStore:
    """An R2 double honouring If-None-Match: *."""

    def __init__(self) -> None:
        self.objects: dict[tuple[str, str], bytes] = {}
        self.puts = 0
        self.heads = 0
        self.lists = 0
        self.page_size = 1000

    def get(self, bucket: str, key: str) -> Reply:
        b = self.objects.get((bucket, key))
        return Reply(200, b) if b is not None else Reply(404)

    def put(
        self,
        bucket: str,
        key: str,
        body: bytes,
        if_match: str | None = None,
        if_none_match: str | None = None,
        content_type: str = "",
    ) -> Reply:
        self.puts += 1
        if if_none_match == "*" and (bucket, key) in self.objects:
            return Reply(412)
        self.objects[(bucket, key)] = body
        return Reply(200, b"", f'"{hashlib.md5(body, usedforsecurity=False).hexdigest()}"')

    def head(self, bucket: str, key: str) -> Reply:
        self.heads += 1
        b = self.objects.get((bucket, key))
        if b is None:
            return Reply(404)
        return Reply(200, b"", f'"{hashlib.md5(b, usedforsecurity=False).hexdigest()}"', len(b))

    def list_page(self, bucket: str, prefix: str, token: str | None = None) -> Any:
        """One ListObjectsV2 page of `page_size` keys after `token` (the last key of the previous page), in key order."""
        from quantdesk_market_data.r2 import Listed, ListPage

        self.lists += 1
        keys = sorted(
            k for b, k in self.objects if b == bucket and k.startswith(prefix) and (token is None or k > token)
        )
        page, more = keys[: self.page_size], len(keys) > self.page_size
        objs = [Listed(k, len(self.objects[(bucket, k)]), self._etag(self.objects[(bucket, k)])) for k in page]
        return ListPage(200, objs, page[-1] if more else None)

    @staticmethod
    def _etag(b: bytes) -> str:
        return f'"{hashlib.md5(b, usedforsecurity=False).hexdigest()}"'


def sealed_session(root: Path) -> Path:
    r = rec(root)
    r.record("sip", [{"T": "q", "S": "A"}], T)
    r.record("opra", [{"T": "q", "S": "B"}], T)
    r.flush()
    r.seal("2026-11-30")
    return root / "2026-11-30"


def test_upload_puts_every_part_then_the_manifest_last_and_writes_a_receipt(tmp_path: Path) -> None:
    folder, store = sealed_session(tmp_path), MemoryStore()
    out = upload(folder, store, "qd-md-tape")
    assert out["verified"] and [o["key"].rsplit("/", 1)[1] for o in out["objects"]][-1] == MANIFEST
    assert files_of(folder)[-1] == MANIFEST and receipt_ok(folder, "qd-md-tape")


def test_upload_all_is_idempotent_and_skips_receipted_sessions(tmp_path: Path) -> None:
    sealed_session(tmp_path)
    store = MemoryStore()
    assert upload_all(tmp_path, store, "qd-md-tape")[0]["verified"]
    puts = store.puts
    assert upload_all(tmp_path, store, "qd-md-tape") == [] and store.puts == puts


def test_an_object_already_in_the_bucket_with_other_bytes_is_never_overwritten(tmp_path: Path) -> None:
    folder, store = sealed_session(tmp_path), MemoryStore()
    store.objects[("qd-md-tape", "tape/2026-11-30/sip-0001.jsonl.gz")] = b"different"
    out = upload(folder, store, "qd-md-tape")
    assert not out["verified"] and "exists with other bytes" in out["problems"][0]
    assert store.objects[("qd-md-tape", "tape/2026-11-30/sip-0001.jsonl.gz")] == b"different"
    assert not receipt_ok(folder, "qd-md-tape")


def test_put_once_accepts_the_same_bytes_already_there_and_checks_the_etag() -> None:
    s = MemoryStore()
    assert put_once(s, "b", "k", b"x") is None
    assert put_once(s, "b", "k", b"x") is None  # 412, read back, identical
    bad = MemoryStore()
    bad.put = lambda *a, **k: Reply(200, b"", '"' + "0" * 32 + '"')  # type: ignore[method-assign]
    assert "etag mismatch" in (put_once(bad, "b", "k", b"x") or "")


def test_an_unverifiable_session_is_not_uploaded(tmp_path: Path) -> None:
    folder, store = sealed_session(tmp_path), MemoryStore()
    (folder / "sip-0001.jsonl.gz").write_bytes(b"corrupt")
    out = upload(folder, store, "qd-md-tape")
    assert not out["verified"] and store.puts == 0


def test_the_bucket_must_be_a_qd_bucket() -> None:
    assert bucket_of({"QD_MD_TAPE_BUCKET": "qd-market-data-tape"}) == "qd-market-data-tape"
    for env in ({}, {"QD_MD_TAPE_BUCKET": "trading-backups"}):
        with pytest.raises(ValueError, match="qd-"):
            bucket_of(env)


def test_sigv4_signing_is_deterministic_and_covers_the_payload_hash() -> None:
    now = dt.datetime(2026, 11, 30, 22, 0, tzinfo=dt.UTC)
    a = sign("PUT", "h.r2.cloudflarestorage.com", "/b/k", {"if-none-match": "*"}, "ab" * 32, "AKID", "SECRET", now)
    b = sign("PUT", "h.r2.cloudflarestorage.com", "/b/k", {"if-none-match": "*"}, "ab" * 32, "AKID", "SECRET", now)
    c = sign("PUT", "h.r2.cloudflarestorage.com", "/b/k", {"if-none-match": "*"}, "cd" * 32, "AKID", "SECRET", now)
    assert a == b and a["authorization"] != c["authorization"]
    assert a["authorization"].startswith("AWS4-HMAC-SHA256 Credential=AKID/20261130/auto/s3/aws4_request")
    assert "SECRET" not in json.dumps(a)
    with pytest.raises(ValueError, match="32 hex"):
        R2("not-an-account", KEY, SECRET)


def test_concurrent_flushes_never_pick_the_same_part_number(tmp_path: Path) -> None:
    import threading

    r = rec(tmp_path, flush_rows=10**9)
    errs: list[BaseException] = []

    def work(i: int) -> None:
        try:
            for j in range(20):
                r.record("sip", [{"T": "q", "n": i * 100 + j}], T)
                r.flush()
        except BaseException as e:  # noqa: BLE001
            errs.append(e)

    ts = [threading.Thread(target=work, args=(i,)) for i in range(4)]
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    r.flush()
    rows = 0
    for p in (tmp_path / "2026-11-30").glob("sip-*.jsonl.gz"):
        rows += len(gzip.decompress(p.read_bytes()).splitlines())
    assert not errs and rows == 80  # every row landed in a part of its own: nothing was overwritten
