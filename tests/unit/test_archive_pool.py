"""The tape archive's bounded upload pool: parts go up `workers` at a time, and every guarantee of the one-at-a-time
upload still holds.

The failure this file names: one session day is tens of thousands of parts, and each part was one PUT, sent only
after the last one answered. The client's own work is under a millisecond a part (signing and hashing); the rest is
the round trip through the egress proxy to the bucket, a few hundred milliseconds. So the job moved a few parts a
second, a session took longer than a run, and the backlog only grew. The pool keeps `workers` PUTs in flight on the client's kept-alive connections,
bounded by a count and by the bytes held, and keeps everything else: write-once creates proved on a 412, resume, the
manifest only after every part is confirmed, the receipt last, the deadline, and the failure that pages.
"""

from __future__ import annotations

import contextlib
import datetime as dt
import logging
import shutil
import threading
import time
from pathlib import Path
from typing import Any

import pytest

import quantdesk_market_data.__main__ as entry
from quantdesk_market_data import archive, logs
from quantdesk_market_data.__main__ import _archive
from quantdesk_market_data.archive import (
    INFLIGHT_BYTES,
    MAX_WORKERS,
    TRIES,
    WORKERS,
    files_of,
    key_of,
    read_receipt,
    receipt_ok,
    receipt_path,
    upload,
    upload_all,
)
from quantdesk_market_data.prune import run
from quantdesk_market_data.settings import Settings
from quantdesk_market_data.tape import MANIFEST
from tests.unit.test_archive_retry import BUCKET, Flaky, Killed, Lines, Sleeps, keys, session
from tests.unit.test_tape import Reply


class Pool(Flaky):
    """Flaky, made safe for threads, that records how many calls and bytes are in flight at once. `gate`, when set,
    holds every part PUT until that many are waiting together (a Barrier: it proves concurrency without timing)."""

    def __init__(self, gate: int = 0, linger: float = 0.0) -> None:
        super().__init__()
        self.lock = threading.Lock()
        self.now = 0
        self.high = 0
        self.now_bytes = 0
        self.high_bytes = 0
        self.manifest_saw: tuple[int, int] | None = None  # (part PUTs in flight, parts present) when the manifest went
        self.gate = threading.Barrier(gate, timeout=10) if gate else None
        self.linger = linger  # seconds a part PUT stays in flight once through the gate, so others can pile up

    def put(self, bucket: str, key: str, body: bytes, *a: Any, **k: Any) -> Reply:
        with self.lock:
            if key.endswith(MANIFEST):
                present = sum(1 for (_, kk) in self.objects if kk.startswith(key.rsplit("/", 1)[0] + "/"))
                self.manifest_saw = (self.now, present)
            self.now += 1
            self.now_bytes += 0 if key.endswith(MANIFEST) else len(body)  # parts' bytes: the manifest goes alone
            self.high = max(self.high, self.now)
            self.high_bytes = max(self.high_bytes, self.now_bytes)
        try:
            if self.gate is not None and not key.endswith(MANIFEST):
                with contextlib.suppress(threading.BrokenBarrierError):  # a tail shorter than `gate`
                    self.gate.wait()
            if self.linger and not key.endswith(MANIFEST):
                time.sleep(self.linger)
            with self.lock:
                return super().put(bucket, key, body, *a, **k)
        finally:
            with self.lock:
                self.now -= 1
                self.now_bytes -= 0 if key.endswith(MANIFEST) else len(body)


def go(folder: Path, store: Flaky, **kw: Any) -> dict[str, Any]:
    kw.setdefault("sleep", Sleeps())
    kw.setdefault("rand", lambda: 0.5)
    kw.setdefault("workers", 4)
    return upload(folder, store, BUCKET, **kw)


# ---- the pool ----
def test_parts_go_up_several_at_once_and_never_more_than_the_workers(tmp_path: Path) -> None:
    folder, store = session(tmp_path, parts=12), Pool(gate=4)
    out = go(folder, store, workers=4)
    assert out["verified"] and receipt_ok(folder, BUCKET)
    assert store.high == 4  # four PUTs were in flight together (the barrier opened), and never a fifth
    assert out["parts_uploaded"] == 13 and out["parts_present"] == 0


def test_the_bytes_in_flight_are_bounded_and_a_part_larger_than_the_bound_still_goes_alone(tmp_path: Path) -> None:
    folder, store = session(tmp_path, parts=10), Pool(gate=2, linger=0.05)
    sizes = sorted((folder / n).stat().st_size for n in files_of(folder)[:-1])
    bound = sizes[-1] + sizes[-2]  # any two parts fit, no three do
    assert sum(sizes[:3]) > bound
    out = go(folder, store, workers=8, inflight_bytes=bound)
    # eight workers, two parts' worth: the gate proves two at once, and while they linger no third starts
    assert out["verified"] and store.high == 2 and store.high_bytes <= bound
    folder2, store2 = session(tmp_path / "b", parts=4), Pool()
    out2 = go(folder2, store2, workers=8, inflight_bytes=1)  # every part is over the bound: one at a time, all sent
    assert out2["verified"] and store2.high == 1


def test_the_manifest_is_sent_only_after_every_part_is_confirmed(tmp_path: Path) -> None:
    folder, store = session(tmp_path, parts=9), Pool(gate=3)
    out = go(folder, store, workers=3)
    assert out["verified"]
    assert store.manifest_saw == (0, 9)  # no part in flight, all nine in the bucket


def test_the_receipt_is_the_same_as_one_at_a_time(tmp_path: Path) -> None:
    a = session(tmp_path / "a", parts=8)
    b = tmp_path / "b" / a.name
    shutil.copytree(a, b)  # the same bytes: two seals could differ in the manifest's sealed_at
    assert go(a, Pool(gate=4), workers=4)["verified"]
    assert go(b, Flaky(), workers=1)["verified"]
    ra, rb = read_receipt(a.parent, a.name), read_receipt(b.parent, b.name)
    assert ra is not None and rb is not None
    drop = {"uploaded_at"}
    assert {k: v for k, v in ra.items() if k not in drop} == {k: v for k, v in rb.items() if k not in drop}
    assert [o["key"] for o in ra["objects"]] == keys(a)  # in file order, the manifest last


# ---- resume, with holes a concurrent run can leave ----
def test_a_resume_over_holes_sends_only_what_is_missing_and_never_overwrites(tmp_path: Path) -> None:
    folder, store = session(tmp_path, parts=8), Pool()
    ks = keys(folder)
    present = [0, 1, 3, 6]  # a killed concurrent run: a prefix, then holes
    for i in present:
        store.objects[(BUCKET, ks[i])] = (folder / files_of(folder)[i]).read_bytes()
    before = {i: store.objects[(BUCKET, ks[i])] for i in present}
    out = go(folder, store, workers=4)
    assert out["verified"] and receipt_ok(folder, BUCKET)
    assert out["parts_present"] == len(present) and out["parts_uploaded"] == len(ks) - len(present)
    assert all(store.objects[(BUCKET, ks[i])] is before[i] for i in present)  # never written again
    assert store.gets == 0  # proved by HEAD (on the 412 too), never read back in full


def test_a_resume_with_another_object_in_a_hole_is_a_mismatch_and_no_manifest_goes(tmp_path: Path) -> None:
    folder, store = session(tmp_path, parts=8), Pool()
    ks = keys(folder)
    store.objects[(BUCKET, ks[0])] = (folder / files_of(folder)[0]).read_bytes()
    store.objects[(BUCKET, ks[5])] = b"other bytes"
    out = go(folder, store, workers=4)
    assert not out["verified"] and out["code"] == "etag_mismatch" and out["index"] == 6
    assert store.objects[(BUCKET, ks[5])] == b"other bytes"
    assert (BUCKET, ks[-1]) not in store.objects and not receipt_path(tmp_path, folder.name).exists()


def test_a_run_killed_mid_window_leaves_no_manifest_or_receipt_and_the_next_run_finishes(tmp_path: Path) -> None:
    days = ("2026-11-16", "2026-11-30")
    for d in days:
        session(tmp_path, d, parts=10)
    old = tmp_path / days[0]
    store = Pool()
    store.script[("PUT", keys(old)[4])] = [Killed()]
    with pytest.raises(Killed):
        upload_all(tmp_path, store, BUCKET, sleep=Sleeps(), workers=4)
    assert (BUCKET, key_of(days[0], MANIFEST)) not in store.objects
    assert not receipt_path(tmp_path, days[0]).exists()
    out = upload_all(tmp_path, store, BUCKET, sleep=Sleeps(), workers=4)
    assert all(r["verified"] for r in out) and [r["session"] for r in out] == list(days)
    assert receipt_ok(old, BUCKET)
    now = dt.datetime(2026, 12, 1, 15, 0, tzinfo=dt.UTC)
    verdicts = {v.session: v for v in run(tmp_path, BUCKET, 7, now, delete=True, store=store).sessions}
    assert verdicts[days[0]].action == "deleted"


# ---- failures and the deadline ----
def test_a_failed_part_stops_new_parts_and_reports_the_lowest_unconfirmed_one(tmp_path: Path) -> None:
    folder, store = session(tmp_path, parts=12), Pool()
    ks = keys(folder)
    store.script[("PUT", ks[2])] = [500] * TRIES
    real_put = store.put

    def put(bucket: str, key: str, *a: Any, **k: Any) -> Reply:
        if key in ks[3:-1]:  # parts after the failing one answer only once its tries are spent
            for _ in range(1000):
                if store.calls.count(("PUT", ks[2])) >= TRIES:
                    break
                time.sleep(0.01)
        return real_put(bucket, key, *a, **k)

    store.put = put  # type: ignore[method-assign]
    out = go(folder, store, workers=3)
    assert not out["verified"] and out["code"] == "status_5xx" and out["index"] == 3
    sent = {k for m, k in store.calls if m == "PUT"}
    # at most the two that took the free slots before part 3 failed; none after them, and no manifest
    assert set(ks[:3]) <= sent <= set(ks[:5])
    assert not receipt_path(tmp_path, folder.name).exists()


def test_a_real_failure_outranks_a_deadline_on_a_lower_part(tmp_path: Path) -> None:
    folder, store = session(tmp_path, parts=6), Pool()
    ks = keys(folder)
    store.script[("PUT", ks[1])] = [503] * TRIES  # part 2's backoff would end past the deadline
    store.script[("PUT", ks[3])] = [403]  # part 4, in flight with it, is refused
    out = go(folder, store, workers=4, deadline=10.0, clock=lambda: 9.5)
    assert not out["verified"] and out["code"] == "status_4xx" and out["index"] == 4
    assert out["problems"][0].startswith("status 403") and "deadline" in out["problems"]


def test_no_new_part_starts_while_one_waits_out_a_429(tmp_path: Path) -> None:
    folder, store = session(tmp_path, parts=8), Pool()
    ks = keys(folder)
    r = Reply(429)
    r.retry_after = 0.3  # type: ignore[attr-defined]
    store.script[("PUT", ks[0])] = [r]
    waits: list[tuple[float, float]] = []
    waiting = threading.Event()  # part 1 is in its wait: the 429 has been seen

    def sleep(s: float) -> None:
        t0 = time.monotonic()
        waiting.set()
        time.sleep(s)
        waits.append((t0, time.monotonic()))

    starts: dict[str, float] = {}
    real_put = store.put

    def put(bucket: str, key: str, *a: Any, **k: Any) -> Reply:
        starts.setdefault(key, time.monotonic())
        if key in ks[1:4]:
            assert waiting.wait(10)  # the rest of the first window answers only once the 429 is seen
        return real_put(bucket, key, *a, **k)

    store.put = put  # type: ignore[method-assign]
    out = go(folder, store, workers=4, sleep=sleep, clock=time.monotonic)
    assert out["verified"] and waits  # part 1, and any part of the window that tried during the hold, waited it out
    end = min(w[1] for w in waits)
    later = [starts[k] for k in ks[4:]]  # the parts after the first window
    assert all(t >= end - 0.05 for t in later)  # none started before part 1's wait was over


def test_the_deadline_starts_no_new_part_and_lets_the_ones_in_flight_finish(tmp_path: Path) -> None:
    folder, store = session(tmp_path, parts=12), Pool(gate=4)
    t = [0.0]

    def clock() -> float:
        return t[0]

    real_put = store.put

    def put(*a: Any, **k: Any) -> Reply:
        r = real_put(*a, **k)
        t[0] = 100.0  # the deadline passes while the first window is in flight
        return r

    store.put = put  # type: ignore[method-assign]
    out = go(folder, store, workers=4, deadline=50.0, clock=clock)
    assert not out["verified"] and out["code"] == "deadline"
    assert out["parts_uploaded"] == 4 and out["index"] == 5  # the window finished; nothing after it started
    assert (BUCKET, keys(folder)[-1]) not in store.objects
    again = go(folder, store, workers=4, deadline=None)
    assert again["verified"] and again["parts_present"] == 4


# ---- a 429 storm: the pool's tries are shared ----
class Storm(Pool):
    """Pool whose part PUTs answer 429 `times` times each (forever when None); every part's first PUT waits until
    `first` of them have arrived, so they are all in flight when the storm starts. `attempts` counts part PUTs."""

    def __init__(self, first: int, times: int | None) -> None:
        super().__init__()
        self.first = threading.Barrier(first, timeout=10)
        self.times = times
        self.seen: dict[str, int] = {}
        self.attempts = 0

    def put(self, bucket: str, key: str, body: bytes, *a: Any, **k: Any) -> Reply:
        if key.endswith(MANIFEST):
            return super().put(bucket, key, body, *a, **k)
        with self.lock:
            n = self.seen.get(key, 0)
            self.seen[key] = n + 1
            self.attempts += 1
        if n == 0:
            with contextlib.suppress(threading.BrokenBarrierError):
                self.first.wait()
        if self.times is None or n < self.times:
            return Reply(429)
        return super().put(bucket, key, body, *a, **k)


def test_a_429_storm_costs_the_parts_in_flight_plus_the_probes_not_every_parts_tries(tmp_path: Path) -> None:
    folder, store = session(tmp_path, parts=8), Storm(first=8, times=None)
    out = go(folder, store, workers=8)
    assert not out["verified"] and out["code"] == "status_429" and out["index"] == 1
    assert store.attempts <= 8 + TRIES - 1  # one at a time: each was TRIES (32 here)
    assert not receipt_path(tmp_path, folder.name).exists()


def test_a_429_storm_that_ends_lets_every_part_through(tmp_path: Path) -> None:
    folder, store, sleeps = session(tmp_path, parts=8), Storm(first=8, times=1), Sleeps()
    out = go(folder, store, workers=8, sleep=sleeps)
    assert out["verified"] and receipt_ok(folder, BUCKET)
    assert store.attempts <= 16 and out["retries"] <= 8
    assert sleeps.seen and all(s > 0 for s in sleeps.seen)  # the hold was waited out before the tries again


def test_a_probe_that_raises_anything_frees_its_slot_and_the_waiting_call_goes_on() -> None:
    """A probe whose call raises an error that is not a transport error (a ValueError here) must still let the next
    call try; otherwise every waiting call would hang until the deadline, or for good without one."""
    from quantdesk_market_data.archive import _Retry

    retry = _Retry(sleep=lambda s: None, clock=time.monotonic, rand=lambda: 0.5, deadline=None)
    retry.storm = 1  # a 429 storm is on: one call at a time
    probing = threading.Event()
    got: list[Any] = []

    def boom() -> Reply:
        probing.set()
        time.sleep(0.1)  # the other call is waiting for the probe slot meanwhile
        raise ValueError("not a transport error")

    def first() -> None:
        with contextlib.suppress(ValueError):
            retry.call(boom, "k1")

    a = threading.Thread(target=first, daemon=True)  # daemon: a hang fails the test, not the whole run
    a.start()
    assert probing.wait(5)
    b = threading.Thread(target=lambda: got.append(retry.call(lambda: Reply(200), "k2")), daemon=True)
    b.start()
    a.join(5)
    b.join(5)
    assert not b.is_alive() and got and got[0].status == 200
    assert retry.storm == 0 and not retry.probing  # the ValueError was not counted as a 429; the 200 ended the storm


# ---- the job ----
def test_the_job_runs_the_pool_and_the_worker_count_is_bounded() -> None:
    from quantdesk_market_data.__main__ import archive_workers
    from quantdesk_market_data.r2 import KEEPALIVE

    assert archive_workers({}) == WORKERS > 1
    assert archive_workers({"QD_MD_ARCHIVE_WORKERS": "4"}) == 4
    assert archive_workers({"QD_MD_ARCHIVE_WORKERS": str(MAX_WORKERS)}) == MAX_WORKERS
    for bad in ("0", "-3", "x", "", "8.0", str(MAX_WORKERS + 1), "0016"):
        assert archive_workers({"QD_MD_ARCHIVE_WORKERS": bad}) == WORKERS
    assert MAX_WORKERS <= KEEPALIVE  # each worker keeps its own connection alive
    assert INFLIGHT_BYTES * 3 <= 512 * 1024 * 1024  # the job's memory_max (jobs.yaml) with room to spare


def test_the_job_passes_the_workers_and_logs_what_the_run_moved(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    seen: list[int] = []
    real = archive.upload_all

    def spy(*a: Any, **kw: Any) -> Any:
        seen.append(kw["workers"])
        return real(*a, **kw)

    keep = Lines()

    class Keep(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            keep.records.append(record)

    real_setup = logs.setup

    def setup_and_keep(level: int = logging.INFO) -> logging.Logger:
        log = real_setup(level)
        log.addHandler(Keep())
        return log

    monkeypatch.setattr(logs, "setup", setup_and_keep)
    monkeypatch.setattr(time, "sleep", lambda s: None)
    monkeypatch.setattr(entry, "upload_all", spy)
    monkeypatch.delenv("QD_MD_ARCHIVE_WORKERS", raising=False)
    tape = tmp_path / "tape"
    a = session(tape, "2026-11-30", parts=5)
    store = Pool()
    store.script[("PUT", keys(a)[1])] = [503]  # one retry
    assert _archive(Settings(data_dir=tmp_path, tape_bucket=BUCKET), tmp_path / "no-secrets", store) == 0
    assert seen == [WORKERS]
    line = next(x for x in keep if x["event"] == "archive")
    size = sum((a / n).stat().st_size for n in files_of(a))
    assert line["workers"] == WORKERS and line["uploaded"] == 6 and line["sent_bytes"] == size
    assert line["retries"] == 1 and line["seconds"] >= 0
    assert "tape/" not in str(line)
