"""The tape archive under a flaky bucket: per-object retries, resume by HEAD, the cause logged, the deadline kept.

The failure this file names: one ~5 GiB session, thousands of parts, one PUT each. A single 429, 5xx or
transport error on one part failed the whole session; the cause was never logged; the next run re-sent every part
already in the bucket and read each one back in full; and the session was hashed before the deadline was looked at.
"""

from __future__ import annotations

import datetime as dt
import json
import logging
import time
from pathlib import Path
from typing import Any

import httpx
import pytest

from quantdesk_market_data import archive, logs, tape
from quantdesk_market_data.__main__ import _archive
from quantdesk_market_data.archive import (
    RETRY_AFTER_MAX_S,
    TRIES,
    files_of,
    key_of,
    receipt_ok,
    receipt_path,
    upload,
    upload_all,
)
from quantdesk_market_data.logs import JsonFormatter
from quantdesk_market_data.prune import run
from quantdesk_market_data.r2 import R2
from quantdesk_market_data.settings import Settings
from quantdesk_market_data.tape import MANIFEST
from tests.unit.test_tape import MemoryStore, Reply, rec

BUCKET = "qd-md-tape"


class Killed(BaseException):
    """The unit's timeout killing the process: not an Exception, so nothing in the archive catches it."""


class Flaky(MemoryStore):
    """MemoryStore with scripted answers per (method, key): an int is a status, an exception is raised, "land" stores
    the object and then raises a transport error (a PUT whose answer was lost). Every call is recorded."""

    def __init__(self) -> None:
        super().__init__()
        self.script: dict[tuple[str, str], list[Any]] = {}
        self.calls: list[tuple[str, str]] = []
        self.gets = 0

    def _next(self, method: str, key: str) -> Any:
        q = self.script.get((method, key))
        return q.pop(0) if q else None

    def get(self, bucket: str, key: str) -> Reply:
        self.calls.append(("GET", key))
        self.gets += 1
        return super().get(bucket, key)

    def head(self, bucket: str, key: str) -> Reply:
        self.calls.append(("HEAD", key))
        step = self._next("HEAD", key)
        if isinstance(step, BaseException):
            raise step
        if isinstance(step, Reply):
            return step
        if isinstance(step, int):
            return Reply(step)
        return super().head(bucket, key)

    def put(
        self,
        bucket: str,
        key: str,
        body: bytes,
        if_match: str | None = None,
        if_none_match: str | None = None,
        content_type: str = "",
    ) -> Reply:
        self.calls.append(("PUT", key))
        step = self._next("PUT", key)
        if step == "land":
            super().put(bucket, key, body, if_match, if_none_match, content_type)
            raise httpx.ReadTimeout("answer lost")
        if isinstance(step, BaseException):
            raise step
        if isinstance(step, Reply):
            self.puts += 1
            return step
        if isinstance(step, int):
            self.puts += 1
            return Reply(step)
        return super().put(bucket, key, body, if_match, if_none_match, content_type)


class Sleeps:
    def __init__(self) -> None:
        self.seen: list[float] = []

    def __call__(self, s: float) -> None:
        self.seen.append(s)


def session(root: Path, day: str = "2026-11-30", parts: int = 3) -> Path:
    """A sealed session of `parts` sip parts (and the manifest)."""
    r = rec(root)
    at = dt.datetime.fromisoformat(f"{day}T15:00:00+00:00")
    for i in range(parts):
        r.record("sip", [{"T": "q", "n": i, "pad": "x" * (50 + i)}], at)
        r.flush()
    assert r.seal(day) is not None
    return root / day


def keys(folder: Path) -> list[str]:
    return [key_of(folder.name, n) for n in files_of(folder)]


def go(folder: Path, store: Flaky, **kw: Any) -> dict[str, Any]:
    kw.setdefault("sleep", Sleeps())
    kw.setdefault("rand", lambda: 0.5)
    return upload(folder, store, BUCKET, **kw)


# ---- 1. per-object retry ----
@pytest.mark.parametrize("status", [429, 500, 502, 503, 504])
def test_a_429_or_5xx_on_one_part_is_retried_and_the_session_is_verified(tmp_path: Path, status: int) -> None:
    folder, store, sleeps = session(tmp_path), Flaky(), Sleeps()
    k = keys(folder)[1]
    store.script[("PUT", k)] = [status, status]
    out = go(folder, store, sleep=sleeps)
    assert out["verified"] and receipt_ok(folder, BUCKET)
    assert store.calls.count(("PUT", k)) == 3 and len(sleeps.seen) == 2
    assert all(s > 0 for s in sleeps.seen)


def test_a_transport_error_is_retried(tmp_path: Path) -> None:
    folder, store = session(tmp_path), Flaky()
    k = keys(folder)[0]
    store.script[("PUT", k)] = [httpx.ConnectError("refused"), httpx.ReadTimeout("slow")]
    store.script[("HEAD", k)] = [httpx.ConnectTimeout("slow")]
    assert go(folder, store)["verified"]


def test_a_put_whose_answer_was_lost_is_proved_by_head_on_the_412_not_failed(tmp_path: Path) -> None:
    folder, store = session(tmp_path), Flaky()
    k = keys(folder)[1]
    store.script[("PUT", k)] = ["land"]
    out = go(folder, store)
    assert out["verified"] and store.calls.count(("PUT", k)) == 2  # the retry got 412, and HEAD proved the bytes
    assert store.gets == 0


def test_the_backoff_grows_has_jitter_and_honours_a_capped_retry_after(tmp_path: Path) -> None:
    folder, store, sleeps = session(tmp_path), Flaky(), Sleeps()
    k = keys(folder)[0]
    store.script[("PUT", k)] = [Reply(503), Reply(503), Reply(503)]
    go(folder, store, sleep=sleeps, rand=lambda: 0.0)
    low = list(sleeps.seen)
    sleeps2, store2 = Sleeps(), Flaky()
    folder2 = session(tmp_path / "b")
    store2.script[("PUT", keys(folder2)[0])] = [Reply(503), Reply(503), Reply(503)]
    go(folder2, store2, sleep=sleeps2, rand=lambda: 1.0)
    assert len(low) == 3 and low == sorted(low) and low[0] < low[-1]  # it grows
    assert all(a < b for a, b in zip(low, sleeps2.seen, strict=True))  # and the jitter moves it
    folder3, store3, sleeps3 = session(tmp_path / "c"), Flaky(), Sleeps()
    k3 = keys(folder3)[0]
    store3.script[("PUT", k3)] = [_with_retry_after(429, 7.0), _with_retry_after(429, 10_000.0)]
    assert go(folder3, store3, sleep=sleeps3)["verified"]
    assert sleeps3.seen == pytest.approx(
        [7.0 * 1.125, RETRY_AFTER_MAX_S * 1.125], abs=0.05
    )  # never before it: jitter on top (rand 0.5)


def _with_retry_after(status: int, s: float) -> Reply:
    r = Reply(status)
    r.retry_after = s  # type: ignore[attr-defined]
    return r


def test_a_part_that_keeps_failing_stops_after_the_bounded_tries(tmp_path: Path) -> None:
    folder, store = session(tmp_path), Flaky()
    k = keys(folder)[1]
    store.script[("PUT", k)] = [500] * 50
    out = go(folder, store)
    assert not out["verified"] and out["code"] == "status_5xx" and out["index"] == 2
    assert store.calls.count(("PUT", k)) == TRIES
    assert not receipt_path(tmp_path, folder.name).exists()


@pytest.mark.parametrize("status", [400, 403, 404, 409])
def test_a_4xx_other_than_429_is_never_retried(tmp_path: Path, status: int) -> None:
    folder, store, sleeps = session(tmp_path), Flaky(), Sleeps()
    k = keys(folder)[0]
    store.script[("PUT", k)] = [status]
    out = go(folder, store, sleep=sleeps)
    assert not out["verified"] and out["code"] == "status_4xx" and store.calls.count(("PUT", k)) == 1
    assert sleeps.seen == []


def test_a_429_that_never_ends_is_coded_status_429(tmp_path: Path) -> None:
    folder, store = session(tmp_path), Flaky()
    store.script[("PUT", keys(folder)[0])] = [429] * 10
    out = go(folder, store)
    assert out["code"] == "status_429" and out["index"] == 1


def test_a_transport_error_that_never_ends_is_coded_transport(tmp_path: Path) -> None:
    folder, store = session(tmp_path), Flaky()
    store.script[("PUT", keys(folder)[0])] = [httpx.ConnectError("x")] * 10
    out = go(folder, store)
    assert out["code"] == "transport" and "ConnectError" in out["problems"][0]


def test_r2_reads_a_plain_retry_after_and_ignores_any_other_form() -> None:
    from pydantic import SecretStr

    answers = iter([{"Retry-After": "12"}, {"Retry-After": "Wed, 21 Oct 2026 07:28:00 GMT"}, {}])

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(429, headers=next(answers))

    r2 = R2("a" * 32, SecretStr("k"), SecretStr("s"), client=httpx.Client(transport=httpx.MockTransport(handler)))
    assert [r2.put(BUCKET, "k", b"x").retry_after for _ in range(3)] == [12.0, None, None]


# ---- 2. resume ----
def test_a_second_run_resumes_without_sending_or_reading_back_what_is_already_there(tmp_path: Path) -> None:
    folder, store = session(tmp_path, parts=4), Flaky()
    ks = keys(folder)
    store.script[("PUT", ks[2])] = [500] * TRIES
    first = go(folder, store)
    assert not first["verified"] and first["parts_uploaded"] == 2
    store.calls.clear()
    second = go(folder, store)
    assert second["verified"] and receipt_ok(folder, BUCKET)
    assert [c for c in store.calls if c[0] == "PUT"] == [("PUT", k) for k in ks[2:]]  # only what was missing
    assert store.gets == 0  # HEAD proved the parts already there: nothing read back in full
    assert second["parts_present"] == 2 and second["parts_uploaded"] == 3 and second["parts_total"] == 5


def test_a_part_in_the_bucket_with_another_md5_is_a_mismatch_and_never_overwritten(tmp_path: Path) -> None:
    folder, store = session(tmp_path), Flaky()
    k = keys(folder)[0]
    store.objects[(BUCKET, k)] = b"different"
    out = go(folder, store)
    assert not out["verified"] and out["code"] == "etag_mismatch" and out["index"] == 1
    assert "exists with other bytes" in out["problems"][0]
    assert store.objects[(BUCKET, k)] == b"different" and ("PUT", k) not in store.calls
    assert not receipt_ok(folder, BUCKET)


def test_a_part_in_the_bucket_with_the_md5_but_another_size_is_a_mismatch(tmp_path: Path) -> None:
    folder, store = session(tmp_path), Flaky()
    k = keys(folder)[0]
    body = (folder / files_of(folder)[0]).read_bytes()
    store.objects[(BUCKET, k)] = body
    import hashlib

    md5 = hashlib.md5(body, usedforsecurity=False).hexdigest()
    store.script[("HEAD", k)] = [Reply(200, b"", f'"{md5}"', len(body) + 1)]
    out = go(folder, store)
    assert out["code"] == "etag_mismatch" and not receipt_ok(folder, BUCKET)


def test_without_an_md5_etag_or_a_size_the_part_is_read_back_and_compared(tmp_path: Path) -> None:
    folder, store = session(tmp_path), Flaky()
    ks = keys(folder)
    first = go(folder, store)
    assert first["verified"]
    receipt_path(tmp_path, folder.name).unlink()
    size0 = (folder / files_of(folder)[0]).stat().st_size
    store.script[("HEAD", ks[0])] = [Reply(200, b"", '"abc-2"', size0)]  # a multipart ETag: not an md5
    store.script[("HEAD", ks[1])] = [Reply(200, b"", None, None)]
    store.calls.clear()
    out = go(folder, store)
    assert out["verified"] and store.gets == 2 and out["parts_present"] == len(ks)
    assert [c for c in store.calls if c[0] == "PUT"] == []


def test_a_head_that_answers_neither_200_nor_404_fails_without_a_put(tmp_path: Path) -> None:
    folder, store = session(tmp_path), Flaky()
    k = keys(folder)[0]
    store.script[("HEAD", k)] = [403]
    out = go(folder, store)
    assert out["code"] == "status_4xx" and ("PUT", k) not in store.calls


# ---- 4. deadline ----
def test_the_deadline_is_checked_before_a_session_is_hashed(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    session(tmp_path, "2026-11-27")
    session(tmp_path, "2026-11-30")
    hashed: list[str] = []
    real = tape.verify

    def counting(folder: Path) -> list[str]:
        hashed.append(folder.name)
        return real(folder)

    monkeypatch.setattr(archive, "verify", counting)
    now = [0.0]
    out = upload_all(tmp_path, Flaky(), BUCKET, deadline=-1.0, sleep=Sleeps(), clock=lambda: now[0])
    assert hashed == []
    assert [(r["session"], r["code"], r.get("attempted")) for r in out] == [
        ("2026-11-27", "deadline", False),
        ("2026-11-30", "deadline", False),
    ]


def test_sessions_left_when_the_deadline_passes_are_not_attempted_and_the_next_run_resumes(tmp_path: Path) -> None:
    a = session(tmp_path, "2026-11-27")
    b = session(tmp_path, "2026-11-30")
    store, now = Flaky(), [0.0]

    class Clock:
        def __call__(self) -> float:
            # time passes as parts go up: past the deadline once the first session's parts are all sent
            return 100.0 if store.puts >= len(files_of(a)) else 0.0

    out = upload_all(tmp_path, store, BUCKET, deadline=50.0, sleep=Sleeps(), clock=Clock())
    assert [(r["session"], r["verified"]) for r in out] == [("2026-11-27", True), ("2026-11-30", False)]
    assert out[1]["code"] == "deadline" and out[1]["attempted"] is False
    again = upload_all(tmp_path, store, BUCKET, deadline=None, sleep=Sleeps(), clock=lambda: now[0])
    assert [(r["session"], r["verified"]) for r in again] == [("2026-11-30", True)] and receipt_ok(b, BUCKET)


def test_a_retry_never_sleeps_past_the_deadline(tmp_path: Path) -> None:
    folder, store, sleeps = session(tmp_path), Flaky(), Sleeps()
    k = keys(folder)[0]
    store.script[("PUT", k)] = [_with_retry_after(429, 50.0)] + [503] * 10
    t = [0.0]

    def sleep(s: float) -> None:
        sleeps(s)
        t[0] += s

    out = go(folder, store, deadline=20.0, sleep=sleep, clock=lambda: t[0])
    assert not out["verified"] and out["code"] == "deadline"
    assert sum(sleeps.seen) <= 20.0 and store.calls.count(("PUT", k)) == 1


def test_a_session_interrupted_by_the_deadline_mid_way_is_coded_deadline_with_its_counts(tmp_path: Path) -> None:
    folder, store = session(tmp_path, parts=4), Flaky()
    out = go(folder, store, deadline=10.0, clock=lambda: 100.0 if store.puts >= 2 else 0.0)
    assert out["code"] == "deadline" and out["parts_uploaded"] == 2 and out["index"] == 3
    assert not receipt_path(tmp_path, folder.name).exists()


# ---- 5. oldest first ----
def test_the_backlog_drains_oldest_first(tmp_path: Path) -> None:
    for day in ("2026-11-30", "2026-11-26", "2026-11-27"):
        session(tmp_path, day)
    store = Flaky()
    out = upload_all(tmp_path, store, BUCKET, sleep=Sleeps())
    assert [r["session"] for r in out] == ["2026-11-26", "2026-11-27", "2026-11-30"]
    sessions_put = [k.split("/")[1] for m, k in store.calls if m == "PUT"]
    assert sessions_put == sorted(sessions_put)


# ---- 6. the receipt only when every object is confirmed; a killed run resumes ----
def test_a_run_killed_mid_session_leaves_no_receipt_and_the_next_run_finishes_and_the_prune_accepts_it(
    tmp_path: Path,
) -> None:
    days = ("2026-11-16", "2026-11-17", "2026-11-30")
    for d in days:
        session(tmp_path, d, parts=3)
    store = Flaky()
    old = tmp_path / days[0]
    store.script[("PUT", keys(old)[2])] = [Killed()]  # the third part of the oldest session: the process dies
    with pytest.raises(Killed):
        upload_all(tmp_path, store, BUCKET, sleep=Sleeps())
    assert not receipt_path(tmp_path, days[0]).exists() and store.puts == 2
    assert (BUCKET, key_of(days[0], MANIFEST)) not in store.objects  # the manifest is never sent before the parts
    store.calls.clear()
    out = upload_all(tmp_path, store, BUCKET, sleep=Sleeps())
    assert all(r["verified"] for r in out) and [r["session"] for r in out] == list(days)
    first_puts = [k for m, k in store.calls if m == "PUT" and k.startswith(f"tape/{days[0]}/")]
    assert first_puts == keys(old)[2:]  # only the rest of the killed session was sent
    assert receipt_ok(old, BUCKET)
    now = dt.datetime(2026, 12, 1, 15, 0, tzinfo=dt.UTC)
    verdicts = {v.session: v for v in run(tmp_path, BUCKET, 7, now, delete=True, store=store).sessions}
    assert verdicts[days[0]].action == "deleted" and not old.exists()


# ---- 3. the cause is logged ----
class Lines:
    """The `qd` logger's lines as the JSON the host's journal holds."""

    def __init__(self) -> None:
        self.records: list[logging.LogRecord] = []

    def __iter__(self) -> Any:
        return iter([json.loads(JsonFormatter().format(r)) for r in self.records])


@pytest.fixture
def lines(monkeypatch: pytest.MonkeyPatch) -> Lines:
    keep = Lines()
    seen = keep.records

    class Keep(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            seen.append(record)

    real_setup = logs.setup

    def setup_and_keep(level: int = logging.INFO) -> logging.Logger:
        log = real_setup(level)
        log.addHandler(Keep())
        return log

    monkeypatch.setattr(logs, "setup", setup_and_keep)
    monkeypatch.setattr(time, "sleep", lambda s: None)
    return keep


@pytest.mark.parametrize(
    ("workers", "uploaded"),
    [
        ("1", ((1,), (0,))),  # one at a time: what went before the failed part
        # the job's pool: the first session's three parts were all in flight before the 503s ran out. In the second,
        # a 429 on part 1 stops new parts until its wait is over, so parts 2 and 3 went only if they had started first.
        (None, ((2,), (0, 1, 2))),
    ],
)
def test_each_failed_session_logs_one_archive_problem_line_with_its_cause_and_counts(
    tmp_path: Path,
    lines: Lines,
    monkeypatch: pytest.MonkeyPatch,
    workers: str | None,
    uploaded: tuple[tuple[int, ...], tuple[int, ...]],
) -> None:
    if workers is None:
        monkeypatch.delenv("QD_MD_ARCHIVE_WORKERS", raising=False)
    else:
        monkeypatch.setenv("QD_MD_ARCHIVE_WORKERS", workers)
    tape = tmp_path / "tape"
    a = session(tape, "2026-11-27", parts=3)
    session(tape, "2026-11-30", parts=3)
    store = Flaky()
    store.script[("PUT", keys(a)[1])] = [503] * TRIES
    store.script[("PUT", key_of("2026-11-30", files_of(tape / "2026-11-30")[0]))] = [429] * TRIES
    assert _archive(Settings(data_dir=tmp_path, tape_bucket=BUCKET), tmp_path / "no-secrets", store) == 1
    got = [x for x in lines if x["event"] == "archive_problem"]
    assert [(x["session"], x["code"], x["index"], x["skipped"], x["total"]) for x in got] == [
        ("2026-11-27", "status_5xx", 2, 0, 4),
        ("2026-11-30", "status_429", 1, 0, 4),
    ]
    assert got[0]["uploaded"] in uploaded[0] and got[1]["uploaded"] in uploaded[1]
    text = json.dumps(got)
    assert "tape/" not in text and "r2.cloudflarestorage" not in text and "sip-" not in text
    total = next(x for x in lines if x["event"] == "archive")
    assert total["failed"] == 2 and total["not_attempted"] == 0


def test_a_transport_error_logs_its_class_only(tmp_path: Path, lines: Lines) -> None:
    tape = tmp_path / "tape"
    a = session(tape, "2026-11-27", parts=1)
    store = Flaky()
    secret_url = "https://0123456789abcdef0123456789abcdef.r2.cloudflarestorage.com/qd-md-tape/x"
    store.script[("PUT", keys(a)[0])] = [httpx.ConnectError(f"cannot reach {secret_url}")] * TRIES
    assert _archive(Settings(data_dir=tmp_path, tape_bucket=BUCKET), tmp_path / "no-secrets", store) == 1
    got = [x for x in lines if x["event"] == "archive_problem"]
    assert len(got) == 1 and got[0]["code"] == "transport" and got[0]["exc"] == "ConnectError"
    assert "0123456789abcdef" not in json.dumps(list(lines))


def test_sessions_not_attempted_by_the_deadline_are_listed_on_one_line(
    tmp_path: Path, lines: Lines, monkeypatch: pytest.MonkeyPatch
) -> None:
    tape = tmp_path / "tape"
    session(tape, "2026-11-27")
    session(tape, "2026-11-30")
    import quantdesk_market_data.__main__ as entry

    monkeypatch.setattr(entry, "archive_deadline_s", lambda env: -1.0)
    assert _archive(Settings(data_dir=tmp_path, tape_bucket=BUCKET), tmp_path / "no-secrets", Flaky()) == 1
    got = [x for x in lines if x["event"] == "archive_problem"]
    assert got == [{**got[0], "code": "deadline", "not_attempted": "2026-11-27,2026-11-30"}] and len(got) == 1


# ---- review fixes: a same-size object with other bytes, a PUT's wrong ETag, the manifest last ----
def _same_size_other_bytes(body: bytes) -> bytes:
    return bytes([body[0] ^ 0xFF]) + body[1:]


def test_a_same_size_object_with_other_bytes_on_the_first_part_is_a_mismatch_by_head(tmp_path: Path) -> None:
    folder, store = session(tmp_path), Flaky()
    k = keys(folder)[0]
    other = _same_size_other_bytes((folder / files_of(folder)[0]).read_bytes())
    store.objects[(BUCKET, k)] = other
    out = go(folder, store)
    assert not out["verified"] and out["code"] == "etag_mismatch" and out["index"] == 1
    assert store.objects[(BUCKET, k)] == other and ("PUT", k) not in store.calls and store.gets == 0
    assert not receipt_path(tmp_path, folder.name).exists()


def test_a_same_size_object_with_other_bytes_after_the_gap_is_a_mismatch_by_the_412(tmp_path: Path) -> None:
    folder, store = session(tmp_path, parts=3), Flaky()
    ks = keys(folder)
    other = _same_size_other_bytes((folder / files_of(folder)[2]).read_bytes())
    store.objects[(BUCKET, ks[2])] = other  # the first two are missing, so the PUT is tried first and answers 412
    out = go(folder, store)
    assert not out["verified"] and out["code"] == "etag_mismatch" and out["index"] == 3
    assert ("PUT", ks[2]) in store.calls and store.objects[(BUCKET, ks[2])] == other and store.gets == 0
    assert not receipt_path(tmp_path, folder.name).exists()


def test_a_put_answering_200_with_the_md5_of_other_bytes_fails_and_writes_no_receipt(tmp_path: Path) -> None:
    folder, store = session(tmp_path), Flaky()
    k = keys(folder)[1]
    store.script[("PUT", k)] = [Reply(200, b"", '"' + "0" * 32 + '"')]
    out = go(folder, store)
    assert not out["verified"] and out["code"] == "etag_mismatch" and out["index"] == 2
    assert not receipt_path(tmp_path, folder.name).exists()


@pytest.mark.parametrize("step", [503, 403, "transport", "wrong-etag"])
def test_no_receipt_when_the_manifest_the_last_object_is_not_confirmed(tmp_path: Path, step: Any) -> None:
    folder, store = session(tmp_path), Flaky()
    k = keys(folder)[-1]
    assert k.endswith(MANIFEST)
    if step == "transport":
        store.script[("PUT", k)] = [httpx.ConnectError("x")] * TRIES
    elif step == "wrong-etag":
        store.script[("PUT", k)] = [Reply(200, b"", '"' + "0" * 32 + '"')]
    else:
        store.script[("PUT", k)] = [step] * TRIES
    out = go(folder, store)
    assert not out["verified"] and out["index"] == len(keys(folder)) and out["parts_uploaded"] == len(keys(folder)) - 1
    assert not receipt_path(tmp_path, folder.name).exists() and not receipt_ok(folder, BUCKET)
    assert "manifest_sha256" not in out


# ---- review fixes: the deadline follows the unit's time limit ----
@pytest.mark.parametrize(
    ("raw", "want"),
    [
        (None, 1200.0),  # absent: the 1800 s unit this job ran under before
        ("", 1200.0),
        ("abc", 1200.0),
        ("-7200", 1200.0),
        ("7200.0", 1200.0),
        ("0600", 1200.0),
        ("600", 1200.0),  # nothing would be left after the margin
        ("1800", 1200.0),  # an unit not yet raised: 1800 - 600
        ("3600", 3000.0),
        ("7200", 6600.0),
        ("43200", 6600.0),  # never more than the budget this job is written for
    ],
)
def test_the_deadline_is_the_units_limit_less_600_s_capped_and_1200_s_without_one(raw: str | None, want: float) -> None:
    from quantdesk_market_data.__main__ import archive_deadline_s

    env = {} if raw is None else {"QD_JOB_TIMEOUT_S": raw}
    assert archive_deadline_s(env) == want


def test_the_job_reads_its_deadline_from_the_unit(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import quantdesk_market_data.__main__ as entry

    seen: list[float] = []
    real = archive.upload_all

    def spy(root: Path, store: Any, bucket: str, deadline: float | None = None, **kw: Any) -> Any:
        assert deadline is not None
        seen.append(deadline - time.monotonic())
        return real(root, store, bucket, deadline, **kw)

    monkeypatch.setattr(entry, "upload_all", spy)
    monkeypatch.setattr(time, "sleep", lambda s: None)
    session(tmp_path / "tape")
    for raw, want in (("3600", 3000.0), (None, 1200.0)):
        if raw is None:
            monkeypatch.delenv("QD_JOB_TIMEOUT_S", raising=False)
        else:
            monkeypatch.setenv("QD_JOB_TIMEOUT_S", raw)
        seen.clear()
        _archive(Settings(data_dir=tmp_path, tape_bucket=BUCKET), tmp_path / "no-secrets", Flaky())
        assert len(seen) == 1 and want - 5 < seen[0] <= want


# ---- review fixes: the deadline alone pages only when a session has waited a second night ----
def _paged(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, str]]:
    import quantdesk_market_data.__main__ as entry
    from quantdesk_market_data import pages

    got: list[tuple[str, str]] = []

    def page(p: Any, key: str, code: str, *a: Any, **k: Any) -> None:
        got.append(("page", code))
        pages.page(p, key, code, *a, **k)

    def recovered(p: Any, key: str, code: str) -> None:
        got.append(("recovered", code))
        pages.recovered(p, key, code)

    monkeypatch.setattr(entry, "page", page)
    monkeypatch.setattr(entry, "recovered", recovered)
    return got


def test_only_the_newest_session_left_by_the_deadline_is_logged_not_paged(
    tmp_path: Path, lines: Lines, monkeypatch: pytest.MonkeyPatch
) -> None:
    import quantdesk_market_data.__main__ as entry

    tape = tmp_path / "tape"
    session(tape, "2026-11-27")
    session(tape, "2026-11-30")
    store = Flaky()
    monkeypatch.setattr(entry, "archive_deadline_s", lambda env: 3600.0)
    # the first session goes up; then time is up before the newest one is started
    real = archive.upload_all

    def first_only(root: Path, s: Any, bucket: str, deadline: float | None = None, **kw: Any) -> Any:
        return real(
            root,
            s,
            bucket,
            deadline,
            clock=lambda: 0.0 if s.puts < len(files_of(tape / "2026-11-27")) else 10**12,
            **kw,
        )

    monkeypatch.setattr(entry, "upload_all", first_only)
    got = _paged(monkeypatch)
    assert _archive(Settings(data_dir=tmp_path, tape_bucket=BUCKET), tmp_path / "no-secrets", store) == 1
    assert ("page", "ARCHIVE_UPLOAD_FAILED") not in got
    problem = [x for x in lines if x["event"] == "archive_problem"]
    assert problem and problem[-1]["not_attempted"] == "2026-11-30"


def test_a_session_left_by_the_deadline_a_second_night_pages(
    tmp_path: Path, lines: Lines, monkeypatch: pytest.MonkeyPatch
) -> None:
    import quantdesk_market_data.__main__ as entry

    tape = tmp_path / "tape"
    session(tape, "2026-11-27")
    session(tape, "2026-11-30")  # 2026-11-27 is not the newest: it was there for an earlier night's run
    monkeypatch.setattr(entry, "archive_deadline_s", lambda env: -1.0)
    got = _paged(monkeypatch)
    assert _archive(Settings(data_dir=tmp_path, tape_bucket=BUCKET), tmp_path / "no-secrets", Flaky()) == 1
    assert ("page", "ARCHIVE_UPLOAD_FAILED") in got


def test_a_real_failure_beside_a_deadline_still_pages(
    tmp_path: Path, lines: Lines, monkeypatch: pytest.MonkeyPatch
) -> None:
    tape = tmp_path / "tape"
    a = session(tape, "2026-11-30")
    store = Flaky()
    store.script[("PUT", keys(a)[0])] = [403]
    got = _paged(monkeypatch)
    assert _archive(Settings(data_dir=tmp_path, tape_bucket=BUCKET), tmp_path / "no-secrets", store) == 1
    assert ("page", "ARCHIVE_UPLOAD_FAILED") in got
