# Ported from trading-lab-research@96b66c09 src/wt/lab/archive.py; changes: gzip JSONL sessions sealed by tape.py, bucket and credentials from qd_ secret files and QD_MD_TAPE_BUCKET, upload and verify only (prune: prune.py).
"""The tape's archive: each sealed session uploaded write-once, verified, and only then marked with a receipt.

Every object is a conditional create (`If-None-Match: *`); an object that already exists must hold the same bytes.
Every part is uploaded, the manifest last, so a bucket holding a manifest holds the whole session. Receipts are kept
in `<tape root>/receipts/<session>.json`. This module deletes nothing, on disk or in the bucket. Local session folders
are deleted only by `prune.py` (the `prune --delete` command), and only against these receipts; nothing in this
repository ever deletes from the bucket.

Each call to the bucket is tried up to `TRIES` times on a 429, a 5xx or a transport error, with backoff and jitter
(a 429: the bucket's Retry-After, capped, with jitter on top, shared by every call; see `_Retry`), never past the
run's deadline; any other answer is final. A session an
earlier run left part way is resumed: an object the bucket already holds with the local md5 (its single-PUT ETag)
and size is not sent again, and one it holds with other bytes fails the session and is never overwritten.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import random
import re
import threading
import time
from collections.abc import Callable, Mapping
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final, Protocol

import httpx

from quantdesk_market_data.tape import MANIFEST, atomic_write, sha256_file, verify

RECEIPTS: Final = "receipts"
MAX_PART_BYTES: Final = 64 * 1024 * 1024
BUCKET_PREFIX: Final = "qd-"
TRIES: Final = 4  # tries per call to the bucket for a 429, a 5xx or a transport error; any other answer is final
BACKOFF_BASE_S: Final = 2.0  # before try n+1: min(max, base * 2**(n-1)), times a jitter in [0.5, 1)
BACKOFF_MAX_S: Final = 30.0
RETRY_AFTER_MAX_S: Final = 60.0  # the bucket's Retry-After is honoured up to this
# The job's pool (`QD_MD_ARCHIVE_WORKERS`, read by `__main__.archive_workers`): parts in flight at once, and the bytes
# they may hold together. Each part costs the client under a millisecond; the rest is the round trip to the bucket
# (a few hundred milliseconds through the egress proxy), so throughput grows with the parts in flight. The job's memory_max is
# 512M; a part over INFLIGHT_BYTES (up to MAX_PART_BYTES) still goes, alone.
WORKERS: Final = 16
MAX_WORKERS: Final = 32
INFLIGHT_BYTES: Final = 128 * 1024 * 1024
_RUN_ONLY: Final = frozenset({"sent_bytes", "retries", "seconds"})  # what this run moved: never in a receipt
_MD5: Final = re.compile(r"[0-9a-f]{32}")
_TRANSPORT: Final = (httpx.TransportError, OSError)


class Reply(Protocol):
    status: int
    body: bytes
    etag: str | None


class Store(Protocol):
    def get(self, bucket: str, key: str) -> Reply: ...

    def head(self, bucket: str, key: str) -> Reply: ...

    def put(
        self,
        bucket: str,
        key: str,
        body: bytes,
        if_match: str | None = None,
        if_none_match: str | None = None,
        content_type: str = "application/octet-stream",
    ) -> Reply: ...


def key_of(session: str, name: str) -> str:
    return f"tape/{session}/{name}"


def _sha(b: bytes) -> str:
    return hashlib.sha256(b).hexdigest()


def bucket_of(env: Mapping[str, str]) -> str:
    """The tape bucket from `QD_MD_TAPE_BUCKET`; its name must start `qd-` so the tape never lands in another bucket."""
    b = env.get("QD_MD_TAPE_BUCKET", "")
    if not b.startswith(BUCKET_PREFIX):
        raise ValueError(f"the tape bucket must be named {BUCKET_PREFIX}* (QD_MD_TAPE_BUCKET)")
    return b


def put_once(store: Store, bucket: str, key: str, body: bytes) -> str | None:
    """None when the object now holds exactly `body`; otherwise why not. One try each, no retry (`upload` does not use it)."""
    r = store.put(bucket, key, body, if_none_match="*")
    if r.status in (200, 201):
        etag = (r.etag or "").strip('"')
        if len(etag) == 32 and all(c in "0123456789abcdef" for c in etag.lower()):
            return (
                None
                if etag.lower() == hashlib.md5(body, usedforsecurity=False).hexdigest()
                else f"etag mismatch on {key}"
            )
        g = store.get(bucket, key)
        return None if g.status == 200 and _sha(g.body) == _sha(body) else f"{key} unreadable after upload"
    if r.status == 412:  # already there: it must be the same bytes
        g = store.get(bucket, key)
        if g.status != 200:
            return f"{key} exists but read back status {g.status} (retried next run)"
        return None if _sha(g.body) == _sha(body) else f"{key} exists with other bytes"
    return f"status {r.status} on {key}"


class Failed(Exception):
    """One object could not be confirmed. `code` is what the log line carries."""

    def __init__(self, code: str, detail: str, exc: str = "", retry_after: float | None = None) -> None:
        super().__init__(detail)
        self.code, self.detail, self.exc, self.retry_after = code, detail, exc, retry_after


class _Deadline(Exception):
    pass


def _md5_of(etag: str | None) -> str | None:
    """The md5 a single-PUT ETag holds (quotes and a `W/` mark removed); None for a multipart ETag (`<hex>-<n>`) or
    none at all."""
    e = (etag or "").removeprefix("W/").strip('"').lower()
    return e if _MD5.fullmatch(e) else None


def _status_code(status: int) -> str:
    if status == 429:
        return "status_429"
    return "status_5xx" if 500 <= status <= 599 else "status_4xx"


@dataclass
class _Retry:
    """Bounded tries for one call to the bucket: a 429, a 5xx or a transport error is tried again, after a backoff
    with jitter, never past the deadline. Any other answer is returned.

    A 429 is the bucket (or the proxy) asking the whole client to slow down, so it is shared by the pool's threads: it
    sets a hold (the Retry-After, capped, or the backoff, with jitter added on top) that every call waits out before
    its next try (a new part's first try too). While a 429 storm lasts, one call at a time tries
    (the probe); the others wait without spending their tries. Each probe that gets a 429 counts once, and after TRIES
    of them the storm has spent the pool's tries: every call still waiting fails `status_429`, without a request. Any
    answer below 500 other than 429 ends the storm; its hold still runs its time. So a storm costs the parts already in flight plus TRIES - 1
    probes, not TRIES for every part. One call alone (workers=1) tries exactly as before."""

    sleep: Callable[[float], None]
    clock: Callable[[], float]
    rand: Callable[[], float]
    deadline: float | None
    retries: int = 0  # tries after the first, across every call (the pool's threads share it)
    hold_until: float = float("-inf")  # after a 429: no call tries until then
    storm: int = 0  # 429s counted in the current storm (the first, then the probes')
    served: float = float("-inf")  # the latest hold a call has slept through: waited once, not again by each call
    probing: bool = False

    def __post_init__(self) -> None:
        self._cond = threading.Condition()

    def call(self, fn: Callable[[], Reply], what: str) -> Reply:
        last = Failed("transport", f"no try on {what}")
        for attempt in range(TRIES):
            if attempt:
                if last.code != "status_429":  # a 429's wait is the shared hold, waited in _admit
                    self._wait(attempt, last)
                with self._cond:
                    self.retries += 1
            probe = self._admit(what)
            try:
                r = fn()
            except _TRANSPORT as e:
                self._settle(probe, "other")
                last = Failed("transport", f"{e.__class__.__name__} on {what}", exc=e.__class__.__name__)
                continue
            except BaseException:  # any other error (or a kill): free the probe slot, then raise it as before
                self._settle(probe, "other")
                raise
            if r.status == 429:
                after = getattr(r, "retry_after", None)
                last = Failed(
                    "status_429",
                    f"status {r.status} on {what}",
                    retry_after=float(after) if isinstance(after, int | float) else None,
                )
                self._settle(probe, "429", last.retry_after)
                continue
            self._settle(probe, "other" if 500 <= r.status <= 599 else "ok")
            if 500 <= r.status <= 599:
                last = Failed(_status_code(r.status), f"status {r.status} on {what}")
                continue
            return r
        raise last

    def _admit(self, what: str) -> bool:
        """Wait until this call may try: past the hold, and, during a storm, as the one probe. True for the probe."""
        with self._cond:
            while True:
                if self.storm >= TRIES:
                    raise Failed("status_429", f"status 429 on {what}")
                hold = self.hold_until
                if hold > self.served:  # a hold not yet slept through (once slept, its time has passed)
                    pause = hold - self.clock()
                    if pause > 0:
                        if self.deadline is not None and self.clock() + pause > self.deadline:
                            raise _Deadline  # no try that would start past the deadline
                        self._cond.release()
                        try:
                            self.sleep(pause)
                        finally:
                            self._cond.acquire()
                    self.served = max(self.served, hold)
                    continue
                if self.storm == 0:
                    return False
                if not self.probing:
                    self.probing = True
                    return True
                if self.deadline is not None and self.clock() > self.deadline:
                    raise _Deadline
                self._cond.wait(0.05)

    def _settle(self, probe: bool, outcome: str, retry_after: float | None = None) -> None:
        with self._cond:
            if probe:
                self.probing = False
            if outcome == "429":
                if probe or self.storm == 0:
                    self.storm += 1
                backoff = min(BACKOFF_MAX_S, BACKOFF_BASE_S * 2 ** (self.storm - 1)) * (0.5 + self.rand() / 2)
                after = retry_after is not None and retry_after >= 0
                # the bucket's Retry-After, capped, never shortened: jitter only adds, so the pool does not try at once
                pause = min(retry_after or 0.0, RETRY_AFTER_MAX_S) * (1 + self.rand() / 4) if after else backoff
                self.hold_until = max(self.hold_until, self.clock() + pause)
            elif outcome == "ok":  # the bucket takes requests again: the storm is over (its hold still runs out)
                self.storm = 0
            self._cond.notify_all()

    def _wait(self, attempt: int, last: Failed) -> None:
        pause = min(BACKOFF_MAX_S, BACKOFF_BASE_S * 2 ** (attempt - 1)) * (0.5 + self.rand() / 2)
        if self.deadline is not None and self.clock() + pause > self.deadline:
            raise _Deadline  # no try that would start past the deadline
        self.sleep(pause)


def _same_bytes(store: Store, bucket: str, key: str, body: bytes, md5: str, retry: _Retry) -> bool | None:
    """Whether the bucket holds exactly `body` at `key`: True, False, or None when there is no object. A HEAD whose
    ETag is an md5 and whose size is given decides; otherwise the object is read back and compared."""
    h = retry.call(lambda: store.head(bucket, key), key)
    if h.status == 404:
        return None
    if h.status != 200:
        raise Failed(_status_code(h.status), f"HEAD status {h.status} on {key}")
    tag, size = _md5_of(h.etag), getattr(h, "size", None)
    if isinstance(size, int) and size != len(body):
        return False
    if tag is not None and tag != md5:
        return False
    if tag is not None and isinstance(size, int):
        return True
    g = retry.call(lambda: store.get(bucket, key), key)  # no md5 ETag or no size: the bytes themselves
    if g.status != 200:
        raise Failed(_status_code(g.status), f"GET status {g.status} on {key}")
    return _sha(g.body) == _sha(body)


def _confirm(store: Store, bucket: str, key: str, body: bytes, retry: _Retry, ask_first: bool) -> bool:
    """Make sure the bucket holds `body` at `key`, write-once. True when it was sent now, False when it was already
    there. `ask_first`: HEAD before the PUT (a resumed session); a session whose objects are known not to be there
    yet goes straight to the conditional PUT, whose 412 is then proved the same way."""
    md5 = hashlib.md5(body, usedforsecurity=False).hexdigest()
    if ask_first:
        same = _same_bytes(store, bucket, key, body, md5, retry)
        if same is True:
            return False
        if same is False:
            raise Failed("etag_mismatch", f"{key} exists with other bytes")
    r = retry.call(lambda: store.put(bucket, key, body, if_none_match="*"), key)
    if r.status in (200, 201):
        tag = _md5_of(r.etag)
        if tag is not None:
            if tag != md5:
                raise Failed("etag_mismatch", f"etag mismatch on {key}")
            return True
        g = retry.call(lambda: store.get(bucket, key), key)
        if g.status == 200 and _sha(g.body) == _sha(body):
            return True
        raise Failed("verify", f"{key} unreadable after upload")
    if r.status == 412:  # there already: an earlier run, or this run's try whose answer was lost
        same = _same_bytes(store, bucket, key, body, md5, retry)
        if same is True:
            return False
        raise Failed("etag_mismatch" if same is False else "verify", f"{key} exists with other bytes")
    raise Failed(_status_code(r.status), f"status {r.status} on {key}")


def sealed(root: Path) -> list[Path]:
    return (
        sorted(p for p in root.iterdir() if p.is_dir() and p.name != RECEIPTS and (p / MANIFEST).exists())
        if root.exists()
        else []
    )


def receipt_path(root: Path, session: str) -> Path:
    return root / RECEIPTS / f"{session}.json"


def read_receipt(root: Path, session: str) -> dict[str, Any] | None:
    try:
        doc = json.loads(receipt_path(root, session).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    return doc if isinstance(doc, dict) and doc.get("verified") else None


def receipt_ok(folder: Path, bucket: str) -> bool:
    doc = read_receipt(folder.parent, folder.name)
    return (
        doc is not None and doc.get("manifest_sha256") == sha256_file(folder / MANIFEST) and doc.get("bucket") == bucket
    )


def files_of(folder: Path) -> list[str]:
    """Every part of the session folder, the manifest last."""
    return [*sorted(p.name for p in folder.glob("*.jsonl.gz")), MANIFEST]


class _TooBig(Exception):
    pass


@dataclass
class _Stop:
    """Why an object was not confirmed: the code and line `upload` reports, and the class of a transport error."""

    code: str
    detail: str
    exc: str = ""


def upload(
    folder: Path,
    store: Store,
    bucket: str,
    deadline: float | None = None,
    *,
    sleep: Callable[[float], None] | None = None,
    clock: Callable[[], float] = time.monotonic,
    rand: Callable[[], float] = random.random,
    workers: int = 1,
    inflight_bytes: int = INFLIGHT_BYTES,
) -> dict[str, Any]:
    """Upload one sealed session; write a receipt only when every object is in place, the manifest last.

    The parts go up `workers` at a time (the job runs `WORKERS`), holding at most `inflight_bytes` together (one larger
    part goes alone). The manifest is sent only once every part is confirmed and none is in flight. No part is started
    after the deadline or after a failure; the ones in flight finish (each within its own retries and the deadline).

    Resumable: while the bucket holds the session's first objects (an earlier run stopped part way), each object is
    asked for by HEAD and an equal one is not sent again. Once one object is found missing and sent, the rest go
    straight to the conditional PUT: a run of several workers can leave holes, and an object that is there after all
    answers 412 and is proved by HEAD. A different one is a mismatch: never overwritten. A failed result carries `code`
    (`status_429`, `status_5xx`, `status_4xx`, `transport`, `etag_mismatch`, `too_big`, `verify`, `deadline`; any
    other failure outranks `deadline`, so it pages), `index` (1-based: the lowest object that failed, or, with only the
    deadline, the lowest one it left) and the part counts. A 429 is shared by the pool (`_Retry`). `sent_bytes`, `retries` and `seconds` say what the run moved; they are not in the receipt."""
    names = files_of(folder)
    out: dict[str, Any] = {
        "session": folder.name,
        "objects": [],
        "problems": [],
        "parts_uploaded": 0,
        "parts_present": 0,
        "parts_total": len(names),
        "sent_bytes": 0,
        "retries": 0,
        "seconds": 0.0,
    }
    if deadline is not None and clock() > deadline:  # before the session is hashed (every part is read)
        return {**out, "verified": False, "problems": ["deadline"], "code": "deadline", "index": 0}
    problems = verify(folder)
    if problems:
        return {**out, "verified": False, "problems": problems, "code": "verify", "index": 0}
    began = time.monotonic()
    retry = _Retry(sleep or time.sleep, clock, rand, deadline)
    sent_one = threading.Event()  # set once the bucket lacked an object: HEAD first only until then
    done: dict[int, tuple[bool, dict[str, Any]]] = {}
    stops: dict[int, _Stop] = {}

    def one(i: int) -> tuple[bool, dict[str, Any]]:
        path = folder / names[i - 1]
        if path.stat().st_size > MAX_PART_BYTES:
            raise _TooBig
        body = path.read_bytes()
        key = key_of(folder.name, names[i - 1])
        sent = _confirm(store, bucket, key, body, retry, not sent_one.is_set())
        if sent:
            sent_one.set()
        return sent, {"key": key, "sha256": _sha(body), "bytes": len(body)}

    def settle(i: int, run: Callable[[], tuple[bool, dict[str, Any]]]) -> None:
        try:
            done[i] = run()
        except _Deadline:
            stops[i] = _Stop("deadline", "deadline")
        except _TooBig:
            stops[i] = _Stop("too_big", f"{names[i - 1]} too large")
        except Failed as e:
            stops[i] = _Stop(e.code, e.detail, e.exc)

    def late() -> bool:
        return deadline is not None and clock() > deadline

    workers = max(1, min(workers, MAX_WORKERS))  # the R2 client keeps that many connections alive
    parts = range(1, len(names))  # every part; the manifest (the last name) is sent after them
    with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="archive") as pool:
        flight: dict[Future[tuple[bool, dict[str, Any]]], tuple[int, int]] = {}
        held = 0
        nxt = iter(parts)
        i = next(nxt, None)
        while True:
            while i is not None and not stops and len(flight) < workers:
                if late():
                    stops[i] = _Stop("deadline", "deadline")
                    break
                size = (folder / names[i - 1]).stat().st_size
                if size > MAX_PART_BYTES:
                    stops[i] = _Stop("too_big", f"{names[i - 1]} too large")
                    break
                if flight and held + size > inflight_bytes:
                    break  # wait for room; a part over the bound goes once nothing else is in flight
                flight[pool.submit(one, i)] = (i, size)
                held += size
                i = next(nxt, None)
            if not flight:
                break
            finished, _ = wait(flight, return_when=FIRST_COMPLETED)
            for f in sorted(finished, key=lambda f: flight[f][0]):
                n, size = flight.pop(f)
                held -= size
                settle(n, f.result)  # anything else (an OSError, a kill) is raised here, as before the pool
    m = len(names)
    if not stops and len(done) == m - 1:
        if late():
            stops[m] = _Stop("deadline", "deadline")
        else:
            settle(m, lambda: one(m))
    for n in sorted(done):
        sent, obj = done[n]
        out["parts_uploaded" if sent else "parts_present"] += 1
        out["sent_bytes"] += obj["bytes"] if sent else 0
        out["objects"].append(obj)
    if stops:
        real = [n for n in sorted(stops) if stops[n].code != "deadline"]
        first = real[0] if real else min(stops)
        out.update(code=stops[first].code, index=first)
        if stops[first].exc:
            out["exc"] = stops[first].exc
        out["problems"] = [stops[first].detail, *(stops[n].detail for n in sorted(stops) if n != first)]
    out["retries"] = retry.retries
    out["seconds"] = round(time.monotonic() - began, 3)
    out["verified"] = not out["problems"] and len(out["objects"]) == len(names)
    if out["verified"]:
        out.update(
            manifest_sha256=sha256_file(folder / MANIFEST),
            bucket=bucket,
            uploaded_at=dt.datetime.now(dt.UTC).isoformat(timespec="seconds"),
        )
        receipt = {k: v for k, v in out.items() if not k.startswith("parts_") and k not in _RUN_ONLY}
        rp = receipt_path(folder.parent, folder.name)
        rp.parent.mkdir(exist_ok=True)
        atomic_write(rp, (json.dumps(receipt, indent=2, sort_keys=True) + "\n").encode("utf-8"))
    return out


def upload_all(
    root: Path,
    store: Store,
    bucket: str,
    deadline: float | None = None,
    *,
    sleep: Callable[[float], None] | None = None,
    clock: Callable[[], float] = time.monotonic,
    rand: Callable[[], float] = random.random,
    workers: int = 1,
    inflight_bytes: int = INFLIGHT_BYTES,
) -> list[dict[str, Any]]:
    """Every sealed session without a receipt for this bucket, oldest first, so a backlog drains in order. One bad
    session never stops the others, and a session whose folder vanished after it was listed is reported `skipped`,
    not failed. The sessions go one at a time; within one, `upload` sends `workers` parts at once. Once the deadline has passed, each session left is reported `attempted: False`, code `deadline`, and
    is neither hashed nor sent: the next run resumes it."""
    out: list[dict[str, Any]] = []
    for f in sealed(root):  # sorted by name, and the names are ISO dates: the oldest first
        try:  # a session listed a moment ago may be gone (removed from local disk since): skip it, go on
            if not (f / MANIFEST).exists():
                raise FileNotFoundError
            if receipt_ok(f, bucket):
                continue
        except (FileNotFoundError, NotADirectoryError):  # any other error is not a vanished folder: it is raised
            out.append({"session": f.name, "verified": False, "skipped": True, "problems": ["session folder gone"]})
            continue
        if deadline is not None and clock() > deadline:
            out.append(
                {"session": f.name, "verified": False, "attempted": False, "code": "deadline", "problems": ["deadline"]}
            )
            continue
        try:
            out.append(
                upload(
                    f,
                    store,
                    bucket,
                    deadline,
                    sleep=sleep,
                    clock=clock,
                    rand=rand,
                    workers=workers,
                    inflight_bytes=inflight_bytes,
                )
            )
        except Exception as e:  # noqa: BLE001 — a network or disk error on one session: the next run retries
            out.append(
                {
                    "session": f.name,
                    "verified": False,
                    "code": "error",
                    "exc": e.__class__.__name__,
                    "problems": [f"error {e.__class__.__name__}"],
                }
            )
    return out
