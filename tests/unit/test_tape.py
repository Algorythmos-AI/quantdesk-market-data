"""The tape recorder, its manifest chain, and the write-once archive."""

from __future__ import annotations

import datetime as dt
import gzip
import hashlib
import json
from dataclasses import dataclass
from pathlib import Path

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


# ---- archive ----
@dataclass
class Reply:
    status: int
    body: bytes = b""
    etag: str | None = None


class MemoryStore:
    """An R2 double honouring If-None-Match: *."""

    def __init__(self) -> None:
        self.objects: dict[tuple[str, str], bytes] = {}
        self.puts = 0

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
