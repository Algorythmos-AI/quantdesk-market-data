"""The tape's prune: local session folders are deleted only when the archive's receipt accounts for every byte.

`python -m quantdesk_market_data prune` lists; `prune --delete` deletes (the `tape-prune` job, 22:30 New York). A
session is removed only when ALL hold:

  1. it closed strictly more than `QD_MD_TAPE_RETENTION_DAYS` days ago (7 when the environment sets none, in
     `Settings`). A value that is set is refused (exit 2, `TAPE_RETENTION_INVALID`; `TAPE_RETENTION_UNSET` when none
     reaches this module) unless it is plain digits, 1 to 3650, with no padding; it never falls back to the default;
  2. it is a real folder (never a link), it is sealed, it is not the current session, not the newest session folder
     and not the newest sealed one, the session folder after it is sealed (so the manifest chain always has the link
     the next seal needs), and no write is in flight in it (no `*.tmp`);
  3. `receipts/<session>.json` is a verified receipt for the configured bucket, and it accounts for the folder file by
     file: every part and the manifest has an object entry whose key is exactly `tape/<session>/<name>`, whose `bytes`
     is the file's size now and whose `sha256` is the file's sha256 recomputed now; the manifest lists exactly those
     parts with those hashes. The calendar mark (never uploaded) must say what the receipted manifest says. A file that
     nothing accounts for, a symlink, a folder, or one mismatch keeps the WHOLE session;
  4. when `run` is given a store (the command gives it one with `--delete` unless `QD_MD_TAPE_PRUNE_REMOTE_CHECK=0`),
     the bucket confirms every file about to be unlinked: the session's prefix is listed (ListObjectsV2, a thousand
     objects a page), and each file must be listed at its receipted key with the receipt's size and, when the ETag is
     an md5, the local file's md5 (`remote_check`). A page that fails (a transport error, a 429 or a 5xx) is asked
     again with the archive's bounded backoff (`archive._Retry`); a bucket still unreachable after that, or any other
     answer, keeps the session. It is asked after the local checks and before the record, the move or any unlink.
     (Until 2026-12-18 it was a HEAD per object: 150-165 files a second, so one session of 200,000-245,000 parts took
     20-27 of the job's 30 minutes, two never fitted, and one failed HEAD out of 197,422 kept a session for a day.)

A deleting run has a time budget (`run(deadline=...)`; the command gives the unit's limit less `PRUNE_MARGIN_S`): a
session not started by then, or whose bucket check reaches it (checked before every page and every retry), is not
touched and says `deferred` (`PRUNE_OUT_OF_TIME`); the next run takes it, and the command pages while any is deferred.
A session past its bucket check is finished (its local hashing and unlinking, normally well inside the margin); a run
killed in the middle of that leaves the folder under `pruning/`, which the next run finishes. Each session's line is
logged as soon as it is decided (`on_session`), not at the end of the run.

Scope: the listing compares local files with the local receipt the archive job wrote after it uploaded and verified
each object; it never contacts the bucket and reads no secret. Only the deleting run asks the bucket.

How a session goes (`--delete` holds the tape lock for the whole run, `tapelock.py`): a record
`receipts/<session>.pruned.json` (state `pruning`) is written; the folder is moved in one rename to
`<root>/pruning/<session>` (so the tape root never holds a sealed-looking folder with files missing, which the
recorder would seal again); there it is listed and checked against the receipt a second time; its files are unlinked,
the manifest last and only when nothing else is left; the record is rewritten (state `pruned`).

A folder under `pruning/` that is not deleted (it changed on the way, a step failed, the retention was raised) goes
back to the root only when it passes the whole check again: complete and receipted, exactly as a session in the root
must be. Then the record says `kept` with the reason. Any other folder stays under `pruning/` (code `PRUNE_HELD`)
and its record says `partial`, with the count and bytes of the receipted files already unlinked: the root never
holds a session with files missing. A later `--delete` finishes a held folder once it is past the retention and
every file left in it is receipted; a file without a receipt is never deleted.

Every `--delete` run first reconciles the records with the disk: a `pruning` record whose session is whole in the
root becomes `kept`, one whose session is nowhere becomes `pruned`, and a `partial` record whose folder is neither
under `pruning/` nor in the root becomes `pruned` with the counts it has and reason `PRUNE_CLOSED_BY_RECONCILE`. If `pruning/` exists and cannot be opened or
listed, the run refuses (`TAPE_PRUNING_UNREADABLE`): what it holds is unknown, so nothing may be called pruned. A
`pruned` record is never overwritten. Receipts, records and the chain head are never deleted. Nothing is followed or deleted outside the tape root: every file is opened, checked and unlinked
by name through its folder's own descriptor, never by path.
"""

from __future__ import annotations

import contextlib
import datetime as dt
import errno
import functools
import hashlib
import json
import logging
import os
import random
import re
import stat
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Final, Protocol

import httpx

from quantdesk_market_data.archive import RECEIPTS, Failed, _Deadline, _Retry, key_of
from quantdesk_market_data.errors import PruneRefused, TapeLocked
from quantdesk_market_data.tape import DEGRADED_MARK, MANIFEST, session_end, session_key
from quantdesk_market_data.tapelock import tape_lock

log = logging.getLogger("qd")
PRUNING: Final = "pruning"  # <root>/pruning/<session>: a session taken out of the root, its files being unlinked
RECORD_SUFFIX: Final = ".pruned.json"
MAX_RETENTION_DAYS: Final = 3650
_RETENTION: Final = re.compile(r"[1-9][0-9]{0,3}")
_SESSION: Final = re.compile(r"\d{4}-\d{2}-\d{2}")
_PART: Final = re.compile(r"[a-z]+-\d{4,}\.jsonl\.gz")
_SHA: Final = re.compile(r"[0-9a-f]{64}")
_MD5: Final = re.compile(r"[0-9a-f]{32}")
# The deleting command's time budget: the unit's limit (QD_JOB_TIMEOUT_S, jobs.yaml `tape-prune` timeout_s, rendered as
# RuntimeMaxSec) less PRUNE_MARGIN_S, so no session or page is started past it and a session's local work (hashing,
# unlinking) normally ends inside the margin; PRUNE_BUDGET_S when the limit is absent or unreadable (the 1800 s unit)
PRUNE_MARGIN_S: Final = 300
PRUNE_BUDGET_S: Final = 1800.0 - PRUNE_MARGIN_S
OUT_OF_TIME: Final = "PRUNE_OUT_OF_TIME"
_DIR: Final = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
_FILE: Final = os.O_RDONLY | os.O_NOFOLLOW


def retention_days(raw: str | None) -> int:
    """The owner's retention, in whole days (`Settings` gives 7 when the variable is not set). None is a refusal, and
    so is anything but plain digits from 1 to 3650 exactly as written, an empty value included (no sign, no padding,
    no leading zero: a value that needs interpreting is not one to delete by)."""
    if raw is None:
        raise PruneRefused("TAPE_RETENTION_UNSET", "no retention reached the prune")
    if not _RETENTION.fullmatch(raw) or not 1 <= int(raw) <= MAX_RETENTION_DAYS:
        raise PruneRefused("TAPE_RETENTION_INVALID", "QD_MD_TAPE_RETENTION_DAYS must be plain digits, 1 to 3650")
    return int(raw)


def is_session(name: str) -> bool:
    if not _SESSION.fullmatch(name):
        return False
    try:
        dt.date.fromisoformat(name)
    except ValueError:
        return False
    return True


@dataclass
class Verdict:
    """One session's answer. `codes` empty means every file is accounted for and it may be deleted."""

    session: str
    files: int = 0
    bytes: int = 0
    codes: list[str] = field(default_factory=list)
    names: list[str] = field(default_factory=list)  # what would be unlinked, the manifest last
    manifest_sha256: str | None = None
    action: str = "kept"  # kept, unproven, failed, deleted, would_delete, or deferred (out of time, not touched)
    errno_name: str = ""  # the errno of a failed deletion step (a name such as ENOSPC; never a path)

    @property
    def ok(self) -> bool:
        return not self.codes

    def keep(self, code: str) -> None:
        if code not in self.codes:  # one code once, however many files raise it
            self.codes.append(code)

    def failed(self, e: OSError) -> None:
        self.keep("PRUNE_DELETE_FAILED")
        self.action, self.errno_name = "failed", errno.errorcode.get(e.errno or 0, "UNKNOWN")

    def line(self) -> dict[str, Any]:
        """The log line: the session's date, counts and bytes, reason codes. No file name, no path."""
        return {
            "session": self.session,
            "action": self.action,
            "files": self.files,
            "bytes": self.bytes,
            "codes": ",".join(self.codes),
            "errno": self.errno_name,
        }


# ---- reading through a folder's descriptor (nothing here follows a symlink) ----
def _lstat(name: str, dir_fd: int) -> os.stat_result | None:
    try:
        return os.stat(name, dir_fd=dir_fd, follow_symlinks=False)
    except OSError:
        return None


def _names(dir_fd: int) -> list[str]:
    """The entries of the folder this descriptor is open on (by descriptor, so never another folder's)."""
    return sorted(os.listdir(dir_fd))


def _open_dir(name: str, dir_fd: int) -> int | None:
    """A descriptor for a real folder `name` inside `dir_fd`; None for a symlink, a file, or nothing."""
    try:
        return os.open(name, _DIR, dir_fd=dir_fd)
    except OSError:
        return None


def _read(name: str, dir_fd: int, limit: int = 64 * 1024 * 1024) -> tuple[bytes, int] | None:
    """A regular file's bytes and size, opened without following a link; None if it is anything else."""
    try:
        fd = os.open(name, _FILE, dir_fd=dir_fd)
    except OSError:
        return None
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode) or st.st_size > limit:
            return None
        with os.fdopen(os.dup(fd), "rb") as f:
            return f.read(), st.st_size
    except OSError:
        return None
    finally:
        os.close(fd)


def _sha_and_size(name: str, dir_fd: int) -> tuple[str, int] | None:
    try:
        fd = os.open(name, _FILE, dir_fd=dir_fd)
    except OSError:
        return None
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            return None
        h, n = hashlib.sha256(), 0
        with os.fdopen(os.dup(fd), "rb") as f:
            for chunk in iter(lambda: f.read(1 << 20), b""):
                h.update(chunk)
                n += len(chunk)
        return h.hexdigest(), n
    except OSError:
        return None
    finally:
        os.close(fd)


def _md5(name: str, dir_fd: int) -> str | None:
    """A regular file's md5 (what R2 gives as the ETag of an object written in one PUT), read through `dir_fd`."""
    try:
        fd = os.open(name, _FILE, dir_fd=dir_fd)
    except OSError:
        return None
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            return None
        h = hashlib.md5(usedforsecurity=False)
        with os.fdopen(os.dup(fd), "rb") as f:
            for chunk in iter(lambda: f.read(1 << 20), b""):
                h.update(chunk)
        return h.hexdigest()
    except OSError:
        return None
    finally:
        os.close(fd)


def _json(name: str, dir_fd: int) -> dict[str, Any] | None:
    got = _read(name, dir_fd)
    if got is None:
        return None
    try:
        doc = json.loads(got[0].decode("utf-8"))
    except ValueError:
        return None
    return doc if isinstance(doc, dict) else None


# ---- the receipt ----
def receipt_objects(doc: dict[str, Any] | None, session: str, bucket: str, v: Verdict) -> dict[str, tuple[str, int]]:
    """File name -> (sha256, bytes) from a verified receipt for this session and bucket. Empty, with a code on `v`,
    when the receipt is missing, unverified, for another bucket, or holds an entry that cannot be read exactly."""
    if doc is None or doc.get("verified") is not True:
        v.keep("PRUNE_NO_VERIFIED_RECEIPT")
        return {}
    if doc.get("session") != session or doc.get("bucket") != bucket:
        v.keep("PRUNE_RECEIPT_OTHER_BUCKET" if doc.get("session") == session else "PRUNE_RECEIPT_OTHER_SESSION")
        return {}
    out: dict[str, tuple[str, int]] = {}
    objects = doc.get("objects")
    for o in objects if isinstance(objects, list) else [None]:
        key, sha, size = (o.get("key"), o.get("sha256"), o.get("bytes")) if isinstance(o, dict) else (None, None, None)
        prefix = key_of(session, "")
        name = key[len(prefix) :] if isinstance(key, str) and key.startswith(prefix) else ""
        named = name == MANIFEST or bool(_PART.fullmatch(name))  # a plain file name: no separator, no dot segment
        if not named or name in out or not isinstance(sha, str) or not _SHA.fullmatch(sha):
            v.keep("PRUNE_RECEIPT_UNREADABLE")
            return {}
        if isinstance(size, bool) or not isinstance(size, int) or size < 0:
            v.keep("PRUNE_RECEIPT_UNREADABLE")
            return {}
        out[name] = (sha, size)
    if MANIFEST not in out or doc.get("manifest_sha256") != out[MANIFEST][0]:
        v.keep("PRUNE_RECEIPT_UNREADABLE")
        return {}
    return out


def examine(folder_fd: int, session: str, receipt: dict[str, Any] | None, bucket: str, *, leftover: bool) -> Verdict:
    """Check every file in a session folder against its receipt. `leftover` is a folder already under `pruning/`:
    files the receipt names may be gone (an earlier run unlinked them); what remains is held to the same proof."""
    v = Verdict(session)
    try:
        names = _names(folder_fd)
    except OSError:
        v.keep("PRUNE_UNREADABLE")
        return v
    sizes: dict[str, int] = {}
    for name in names:
        st = _lstat(name, folder_fd)
        if st is None:  # listed a moment ago and gone now: the folder is changing under the check
            v.keep("PRUNE_UNREADABLE")
        elif stat.S_ISLNK(st.st_mode):
            v.keep("PRUNE_SYMLINK")
        elif not stat.S_ISREG(st.st_mode):
            v.keep("PRUNE_NOT_A_FILE")
        elif name.endswith(".tmp"):
            v.keep("PRUNE_WRITE_IN_FLIGHT")
        elif name not in (MANIFEST, DEGRADED_MARK) and not _PART.fullmatch(name):
            v.keep("PRUNE_UNKNOWN_FILE")
        else:
            sizes[name] = st.st_size
    v.files, v.bytes = len(sizes), sum(sizes.values())
    if MANIFEST not in sizes and not (leftover and not sizes):
        v.keep("PRUNE_NOT_SEALED")
    if v.codes:
        return v
    want = receipt_objects(receipt, session, bucket, v)
    if v.codes:
        return v
    local = [n for n in sizes if n != DEGRADED_MARK]
    if any(n not in want for n in local):
        v.keep("PRUNE_FILE_WITHOUT_RECEIPT")
    if not leftover and any(n not in sizes for n in want):
        v.keep("PRUNE_RECEIPT_FILE_MISSING")
    if v.codes:
        return v
    for name in local:
        got = _sha_and_size(name, folder_fd)
        if got is None:
            v.keep("PRUNE_UNREADABLE")
        elif got[1] != want[name][1]:
            v.keep("PRUNE_SIZE_MISMATCH")
        elif got[0] != want[name][0]:
            v.keep("PRUNE_CHECKSUM_MISMATCH")
    if v.codes:
        return v
    if MANIFEST in sizes:  # the receipted manifest must list exactly the receipted parts, and cover the mark
        man = _json(MANIFEST, folder_fd)
        parts = man.get("parts") if man is not None else None
        plain = isinstance(parts, list) and all(
            isinstance(p, dict) and isinstance(p.get("file"), str) and isinstance(p.get("sha256"), str) for p in parts
        )
        listed = {p["file"]: p["sha256"] for p in parts} if plain and isinstance(parts, list) else None
        # listed is None: an entry that is not a plain name; a shorter dict: one name twice
        exact = (
            listed is not None
            and len(listed) == len(parts or [])
            and listed == {n: want[n][0] for n in want if n != MANIFEST}
        )
        if man is None or not exact:
            v.keep("PRUNE_MANIFEST_MISMATCH")
        elif DEGRADED_MARK in sizes:
            mark = _json(DEGRADED_MARK, folder_fd)
            same = (
                mark is not None
                and set(mark) == {"calendar", "window"}
                and mark["calendar"] == "degraded" == man.get("calendar")
                and mark["window"] == man.get("window")
            )
            if not same:
                v.keep("PRUNE_MARK_NOT_IN_MANIFEST")
        v.manifest_sha256 = want[MANIFEST][0]
    if v.codes:
        return v
    # unlink order: the mark, the parts, the manifest last (a folder holding its manifest is never sealed again)
    v.names = [n for n in (DEGRADED_MARK,) if n in sizes] + sorted(n for n in local if n != MANIFEST)
    v.names += [MANIFEST] if MANIFEST in sizes else []
    return v


# ---- the bucket's own word ----
class _OutOfTime(Exception):
    """The bucket check would run past the run's deadline: the session is left as it is."""


def remote_check(
    store: Remote,
    bucket: str,
    session: str,
    folder_fd: int,
    names: list[str],
    want: dict[str, tuple[str, int]],
    retry: _Retry | None = None,
) -> str | None:
    """None when the bucket holds every file in `names` (the calendar mark is never uploaded) at its receipted key,
    with the receipt's size and, when the ETag is an md5 (one PUT, as the archive writes), the local file's md5.
    Otherwise a reason: a listing page that still fails after `retry`'s tries (a transport error, a 429, a 5xx) or
    answers another status is `PRUNE_REMOTE_UNREACHABLE`; a page this client cannot read, an object without a plain
    size, or a listing that does not advance is `PRUNE_REMOTE_UNREADABLE`; a file not listed is `PRUNE_REMOTE_MISSING`.
    With several files wrong the reason is that of the earliest in `names`. A file without a receipt is refused
    before anything is asked. Raises `_OutOfTime` when a try would start past `retry`'s deadline.

    The session's prefix is listed page by page (`r2.R2.list_page`); only the names asked about are held, never the
    whole listing (the job runs under a 256M memory cap)."""
    todo = [n for n in names if n != DEGRADED_MARK]
    if any(n not in want for n in todo):
        return "PRUNE_FILE_WITHOUT_RECEIPT"
    if not todo:
        return None
    retry = retry or _Retry(sleep=time.sleep, clock=time.monotonic, rand=random.random, deadline=None)
    order = {n: i for i, n in enumerate(todo)}
    found: dict[int, str] = {}
    prefix = key_of(session, "")
    left = set(todo)
    size_only = [0]
    token: str | None = None
    seen_tokens: set[str] = set()
    while True:
        if retry.deadline is not None and retry.clock() >= retry.deadline:  # no page is asked for past the deadline
            raise _OutOfTime
        try:
            page = retry.call(functools.partial(store.list_page, bucket, prefix, token), f"list {prefix}")
        except _Deadline:
            raise _OutOfTime from None
        except Failed as e:
            log.warning("tape prune bucket unreachable", extra={"session": session, "code": e.code, "exc": e.exc})
            return "PRUNE_REMOTE_UNREACHABLE"
        except httpx.HTTPError as e:  # not a transport error (a body that cannot be decoded, say): nothing is known
            extra = {"session": session, "code": "http", "exc": e.__class__.__name__}
            log.warning("tape prune bucket unreachable", extra=extra)
            return "PRUNE_REMOTE_UNREACHABLE"
        status = getattr(page, "status", None)
        if status != 200:
            log.warning("tape prune bucket unreachable", extra={"session": session, "status": status})
            return "PRUNE_REMOTE_UNREACHABLE"
        if not getattr(page, "readable", False):
            return "PRUNE_REMOTE_UNREADABLE"
        for obj in getattr(page, "objects", []):
            key = getattr(obj, "key", "")
            name = key[len(prefix) :] if isinstance(key, str) and key.startswith(prefix) else None
            if name is None or name not in left:
                continue  # not asked about (an object outside the prefix is never one of the session's)
            left.discard(name)
            why = _matches(obj, folder_fd, name, want[name][1], size_only)
            if why:
                found[order[name]] = why
        token = getattr(page, "next_token", None)
        if not token:
            break
        if not isinstance(token, str) or token in seen_tokens:  # a listing that does not advance: nothing is proven
            return "PRUNE_REMOTE_UNREADABLE"
        seen_tokens.add(token)
    for name in left:
        found[order[name]] = "PRUNE_REMOTE_MISSING"
    if size_only[0]:  # no md5 ETag: those files were confirmed by their size alone (as with a HEAD before)
        log.warning("tape prune confirmed by size only", extra={"session": session, "files": size_only[0]})
    return found[min(found)] if found else None


def _matches(obj: Any, folder_fd: int, name: str, size_wanted: int, size_only: list[int]) -> str | None:
    """One listed object: None when it has the receipt's size (and the local file's md5, when its ETag is one)."""
    size, etag = getattr(obj, "size", None), getattr(obj, "etag", None)
    if isinstance(size, bool) or not isinstance(size, int):
        return "PRUNE_REMOTE_UNREADABLE"
    if size != size_wanted:
        return "PRUNE_REMOTE_SIZE_MISMATCH"
    tag = (etag if isinstance(etag, str) else "").removeprefix("W/").strip('"').lower()
    if _MD5.fullmatch(tag):
        local = _md5(name, folder_fd)
        if local is None:
            return "PRUNE_UNREADABLE"
        if local != tag:
            return "PRUNE_REMOTE_CHECKSUM_MISMATCH"
    else:
        size_only[0] += 1
    return None


# ---- the records (receipts/<session>.pruned.json), written through the receipts folder's descriptor ----
def _write_record(receipts_fd: int, session: str, doc: dict[str, Any]) -> None:
    """Write a record atomically without following a link: the temporary name is created new (`O_EXCL`,
    `O_NOFOLLOW`; whatever sat at that name is unlinked first, and unlinking a link removes the link), then renamed
    over the record's name (a rename replaces a link, it does not write through it)."""
    name = f"{session}{RECORD_SUFFIX}"
    tmp = f"{name}.tmp"
    with contextlib.suppress(FileNotFoundError):
        os.unlink(tmp, dir_fd=receipts_fd)
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o644, dir_fd=receipts_fd)
    with os.fdopen(fd, "wb") as f:
        f.write((json.dumps(doc, indent=2, sort_keys=True) + "\n").encode("utf-8"))
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, name, src_dir_fd=receipts_fd, dst_dir_fd=receipts_fd)
    os.fsync(receipts_fd)


def _record_doc(
    v: Verdict, bucket: str, state: str, started: str, finished: str | None, reason: str = ""
) -> dict[str, Any]:
    return {
        "session": v.session,
        # pruning: under way. pruned: gone from local disk. kept: whole, in the tape root (see reason).
        # partial: held under pruning/, not finished; files and bytes are the receipted files already unlinked.
        "state": state,
        "reason": reason,
        "files": v.files,
        "bytes": v.bytes,
        "manifest_sha256": v.manifest_sha256,
        "bucket": bucket,
        "started_at": started,
        "finished_at": finished,
    }


def _device(fd: int) -> int:
    return os.fstat(fd).st_dev


@dataclass
class Outcome:
    sessions: list[Verdict] = field(default_factory=list)
    deleted_files: int = 0
    deleted_bytes: int = 0

    @property
    def deferred(self) -> list[Verdict]:
        """Sessions not touched because the run's time budget ran out: the next run takes them."""
        return [v for v in self.sessions if v.action == "deferred"]

    @property
    def unproven(self) -> list[Verdict]:
        """Sessions past retention that could not be deleted: no proof, or a deletion that failed."""
        return [v for v in self.sessions if v.action in ("unproven", "failed")]


class Remote(Protocol):
    """What the prune asks of the bucket: one page of the keys under a prefix, with their sizes and ETags
    (`r2.R2.list_page`: `status`, `objects`, `next_token`, `readable`, `retry_after`)."""

    def list_page(self, bucket: str, prefix: str, token: str | None = None) -> Any: ...


class _Changed(Exception):
    """The folder holds something other than what was checked: nothing more is unlinked."""


@dataclass
class _Run:
    """One run's open descriptors and facts. Every name below is relative to one of the descriptors."""

    root_fd: int
    pruning_fd: int | None
    receipts_fd: int | None
    bucket: str
    stamp: str
    cutoff: dt.datetime
    delete: bool
    store: Remote | None = None  # asked before a delete (`remote_check`); None: the local proof only
    real: list[str] = field(default_factory=list)  # date-named REAL folders in the root (no link, no file)
    held: list[str] = field(default_factory=list)  # date-named real folders under pruning/
    sealed: dict[str, bool] = field(default_factory=dict)
    deadline: float | None = None  # `clock()` time after which no session is started and no page is asked for
    clock: Callable[[], float] = time.monotonic
    sleep: Callable[[float], None] = time.sleep

    def out_of_time(self) -> bool:
        return self.deadline is not None and self.clock() >= self.deadline

    # ---- reading ----
    def receipt(self, session: str) -> dict[str, Any] | None:
        return _json(f"{session}.json", self.receipts_fd) if self.receipts_fd is not None else None

    def record(self, session: str) -> dict[str, Any] | None:
        return _json(f"{session}{RECORD_SUFFIX}", self.receipts_fd) if self.receipts_fd is not None else None

    def confirm(self, v: Verdict, folder_fd: int) -> None:
        """Before a delete, with a store: the bucket must hold every file about to be unlinked (`remote_check`).
        A failure is a code on `v`, so the session is kept, exactly as a failed local check keeps it."""
        if self.store is None or not self.delete or not v.ok:
            return
        want = receipt_objects(self.receipt(v.session), v.session, self.bucket, Verdict(v.session))
        try:
            # a fresh retry per session: a 429 storm that spent one session's tries never condemns the next unasked
            retry = _Retry(sleep=self.sleep, clock=self.clock, rand=random.random, deadline=self.deadline)
            why = remote_check(self.store, self.bucket, v.session, folder_fd, v.names, want, retry)
        except _OutOfTime:
            why = OUT_OF_TIME
        if why:
            v.keep(why)

    # ---- writing ----
    def write(self, v: Verdict, state: str, reason: str = "", whole: Verdict | None = None) -> None:
        """Write the session's record. Raises OSError when it cannot (no receipts folder counts)."""
        if self.receipts_fd is None:
            raise OSError(errno.ENOENT, "no receipts folder")
        prior = self.record(v.session) or {}
        started = prior.get("started_at") if prior.get("state") in ("pruning", "partial") else None
        doc = _record_doc(
            whole or v,
            self.bucket,
            state,
            started if isinstance(started, str) else self.stamp,
            None if state == "pruning" else self.stamp,
            reason,
        )
        _write_record(self.receipts_fd, v.session, doc)

    def write_quietly(self, v: Verdict, state: str, reason: str, whole: Verdict | None = None) -> None:
        """A record written on the way out of a failure: if this fails too, the next run's reconcile corrects it."""
        with contextlib.suppress(OSError):
            self.write(v, state, reason, whole)

    def unlinked(self, session: str, folder_fd: int) -> tuple[int, int]:
        """Count and bytes of the receipted files no longer in a folder under pruning/ (the receipt's own sizes).
        With no readable receipt nothing can be counted: an earlier `partial` record's numbers stand."""
        want = receipt_objects(self.receipt(session), session, self.bucket, Verdict(session))
        try:
            here = set(_names(folder_fd))
        except OSError:
            want = {}
        if not want:
            prior = self.record(session) or {}
            files, size = prior.get("files"), prior.get("bytes")
            known = prior.get("state") == "partial" and isinstance(files, int) and isinstance(size, int)
            return (files, size) if known and isinstance(files, int) and isinstance(size, int) else (0, 0)
        gone = [n for n in want if n not in here]
        return len(gone), sum(want[n][1] for n in gone)

    def move_back(self, session: str, folder_fd: int) -> bool:
        """Return a folder from pruning/ to the root in one rename, untouched. Only a folder that still holds its
        manifest goes back (the recorder would seal a folder without one again), and only into a free name."""
        st = _lstat(MANIFEST, folder_fd)
        if self.pruning_fd is None or st is None or not stat.S_ISREG(st.st_mode):
            return False
        if _lstat(session, self.root_fd) is not None:
            return False
        try:
            os.rename(session, session, src_dir_fd=self.pruning_fd, dst_dir_fd=self.root_fd)
            os.fsync(self.root_fd)
            os.fsync(self.pruning_fd)
        except OSError:
            return False
        return True

    def unlink_all(self, folder_fd: int, v: Verdict) -> None:
        """Unlink the checked names inside the checked folder (by descriptor), the manifest last and only when it is
        the one file left, then remove the empty folder."""
        assert self.pruning_fd is not None
        for name in v.names:
            if name == MANIFEST and _names(folder_fd) != [MANIFEST]:
                raise _Changed
            os.unlink(name, dir_fd=folder_fd)
        os.fsync(folder_fd)
        os.rmdir(v.session, dir_fd=self.pruning_fd)
        os.fsync(self.pruning_fd)

    def settle(self, v: Verdict, folder_fd: int, reason: str) -> None:
        """A folder under pruning/ that is not deleted now. It goes back to the root only when it passes the whole
        check a session in the root must pass (complete and receipted); the record then says `kept`. Anything else
        stays under pruning/ and the record says `partial` with what has been unlinked, so the root never holds a
        session with files missing and a later run can still finish this one under the same receipt check."""
        whole = examine(folder_fd, v.session, self.receipt(v.session), self.bucket, leftover=False)
        if whole.ok and self.move_back(v.session, folder_fd):
            v.keep("PRUNE_MOVED_BACK")
            self.write_quietly(v, "kept", reason, whole)
            return
        v.keep("PRUNE_HELD")
        files, size = self.unlinked(v.session, folder_fd)
        sha = (self.record(v.session) or {}).get("manifest_sha256")
        done = Verdict(v.session, files=files, bytes=size, manifest_sha256=sha if isinstance(sha, str) else None)
        self.write_quietly(done, "partial", reason)

    # ---- step 0: make the records say what the disk says ----
    def reconcile(self) -> None:
        if self.receipts_fd is None:
            return
        for name in _names(self.receipts_fd):
            session = name[: -len(RECORD_SUFFIX)] if name.endswith(RECORD_SUFFIX) else ""
            doc = self.record(session) if is_session(session) else None
            state = doc.get("state") if doc is not None else None
            if doc is None or state not in ("pruning", "partial") or session in self.held:
                continue  # nothing claimed, or what is under pruning/ is dealt with below
            files, size, sha = doc.get("files"), doc.get("bytes"), doc.get("manifest_sha256")
            was = Verdict(
                session,
                files=files if isinstance(files, int) else 0,
                bytes=size if isinstance(size, int) else 0,
                manifest_sha256=sha if isinstance(sha, str) else None,
            )
            if state == "partial":
                # No folder under pruning/ and none in the root: nothing is left on local disk. The record is
                # closed with the counts it has (what the prune unlinked; a folder removed by hand is not counted)
                # and says who closed it. A folder back in the root is an ordinary session: step 2 decides.
                if _lstat(session, self.root_fd) is None:
                    self.write_quietly(was, "pruned", "PRUNE_CLOSED_BY_RECONCILE")
            elif _lstat(session, self.root_fd) is not None:
                self.write_quietly(was, "kept", "PRUNE_NOT_MOVED")  # the session never left the root
            else:
                self.write_quietly(was, "pruned", "")  # the folder is gone: the run died before saying so

    # ---- step 1: what an earlier run left under pruning/ ----
    def finish(self, session: str) -> Verdict:
        assert self.pruning_fd is not None
        if session in self.real:
            return Verdict(session, codes=["PRUNE_IN_TWO_PLACES"], action="unproven")
        folder_fd = _open_dir(session, self.pruning_fd)
        if folder_fd is None:
            return Verdict(session, codes=["PRUNE_NOT_A_FOLDER"], action="unproven")
        try:
            v = (  # inside the retention (the owner raised it since the move): it is not deleted
                Verdict(session, codes=["PRUNE_LEFTOVER_IN_RETENTION"], action="unproven")
                if session_end(session) >= self.cutoff
                else examine(folder_fd, session, self.receipt(session), self.bucket, leftover=True)
            )
            self.confirm(v, folder_fd)
            if v.codes == [OUT_OF_TIME]:  # left under pruning/ as it is: the next run finishes it
                v.action = "deferred"
                return v
            if not v.ok:
                v.action = "unproven"
                if self.delete:
                    self.settle(v, folder_fd, v.codes[0])
                return v
            if not self.delete:
                v.action = "would_delete"
                return v
            gone_files, gone_bytes = self.unlinked(session, folder_fd)
            sha = (self.record(session) or {}).get("manifest_sha256")
            whole = Verdict(  # what earlier runs unlinked and what this one will: the closed record's totals
                session,
                files=gone_files + v.files,
                bytes=gone_bytes + v.bytes,
                manifest_sha256=v.manifest_sha256 or (sha if isinstance(sha, str) else None),
            )
            try:
                self.unlink_all(folder_fd, v)
                self.write(v, "pruned", whole=whole)
                v.action = "deleted"
            except _Changed:
                v.keep("PRUNE_CHANGED_DURING_PRUNE")
                v.action = "failed"
                self.settle(v, folder_fd, "PRUNE_CHANGED_DURING_PRUNE")
            except OSError as e:
                v.failed(e)
                self.settle(v, folder_fd, "PRUNE_DELETE_FAILED")
            return v
        finally:
            os.close(folder_fd)

    # ---- step 2: a session in the root ----
    def policy(self, session: str, protected: dict[str, str]) -> Verdict | None:
        """The answer that needs no file read, or None when the session is past every rule but the receipt."""
        if session in self.held:
            return Verdict(session, codes=["PRUNE_IN_TWO_PLACES"], action="unproven")
        if session in protected or session_end(session) >= self.cutoff:
            return Verdict(session, codes=[protected.get(session, "PRUNE_WITHIN_RETENTION")])
        after = self.real[self.real.index(session) + 1 :]
        if after and not self.sealed[after[0]]:  # the next seal would chain to this session's manifest
            return Verdict(session, codes=["PRUNE_SUCCESSOR_NOT_SEALED"], action="unproven")
        if (self.record(session) or {}).get("state") == "pruned":  # the audit trail is never overwritten
            return Verdict(session, codes=["PRUNE_RECORD_SAYS_PRUNED"], action="unproven")
        return None

    def one(self, session: str, protected: dict[str, str]) -> Verdict:
        early = self.policy(session, protected)
        if early is not None:
            return early
        if self.out_of_time():
            return Verdict(session, codes=[OUT_OF_TIME], action="deferred")
        folder_fd = _open_dir(session, self.root_fd)
        if folder_fd is None:  # it was a real folder when the root was listed, and is not now
            return Verdict(session, codes=["PRUNE_NOT_A_FOLDER"], action="unproven")
        try:
            v = examine(folder_fd, session, self.receipt(session), self.bucket, leftover=False)
            self.confirm(v, folder_fd)
            if v.codes == [OUT_OF_TIME]:
                v.action = "deferred"
                return v
            if not v.ok:
                v.action = "unproven"
                return v
            if not self.delete:
                v.action = "would_delete"
                return v
            assert self.pruning_fd is not None
            try:
                self.write(v, "pruning")
                os.rename(session, session, src_dir_fd=self.root_fd, dst_dir_fd=self.pruning_fd)  # one step out
                os.fsync(self.root_fd)
            except OSError as e:  # nothing moved, nothing unlinked
                v.failed(e)
                self.write_quietly(v, "kept", "PRUNE_DELETE_FAILED")
                return v
            again = examine(folder_fd, session, self.receipt(session), self.bucket, leftover=False)
            if not again.ok or again.names != v.names:  # it changed between the check and the move
                v.keep("PRUNE_CHANGED_DURING_PRUNE")
                v.action = "unproven"
                self.settle(v, folder_fd, "PRUNE_CHANGED_DURING_PRUNE")
                return v
            try:
                self.unlink_all(folder_fd, v)
                self.write(v, "pruned")
                v.action = "deleted"
            except _Changed:
                v.keep("PRUNE_CHANGED_DURING_PRUNE")
                v.action = "failed"
                self.settle(v, folder_fd, "PRUNE_CHANGED_DURING_PRUNE")
            except OSError as e:
                v.failed(e)
                self.settle(v, folder_fd, "PRUNE_DELETE_FAILED")
            return v
        finally:
            os.close(folder_fd)


def _is_dir(name: str, dir_fd: int) -> bool:
    st = _lstat(name, dir_fd)
    return st is not None and stat.S_ISDIR(st.st_mode)


def _sealed(name: str, dir_fd: int) -> bool:
    """Whether a real session folder holds a manifest, asked through the folder's own descriptor."""
    fd = _open_dir(name, dir_fd)
    if fd is None:
        return False
    try:
        st = _lstat(MANIFEST, fd)
        return st is not None and stat.S_ISREG(st.st_mode)
    finally:
        os.close(fd)


def _protected(real: list[str], sealed: dict[str, bool], now: dt.datetime) -> dict[str, str]:
    """The sessions no retention may touch, with why. Only real folders count: a link or a file with a date for a
    name is neither the newest session nor a sealed one."""
    current = session_key(now)
    out = {s: "PRUNE_CURRENT_SESSION" for s in real if s >= current}
    for group in (real, [s for s in real if sealed[s]]):
        if group:
            out.setdefault(max(group), "PRUNE_MOST_RECENT_SESSION")
    return out


def run(
    root: Path,
    bucket: str,
    retention: int,
    now: dt.datetime,
    *,
    delete: bool,
    store: Remote | None = None,
    deadline: float | None = None,
    clock: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
    on_session: Callable[[Verdict], None] | None = None,
) -> Outcome:
    """List (or, with `delete`, remove) every session the rules allow. Raises PruneRefused when nothing may be
    decided at all: a retention out of range, no tape root, a root or a working folder that is a link or on another
    device, a holding folder that cannot be read, or (with `delete`) the tape lock held by another run. Listing takes no lock and writes nothing."""
    if not 1 <= retention <= MAX_RETENTION_DAYS:
        raise PruneRefused("TAPE_RETENTION_INVALID", "retention must be 1 to 3650 days")
    try:
        root_fd = os.open(root, _DIR)
    except OSError:
        raise PruneRefused("TAPE_ROOT_NOT_A_FOLDER", "the tape root is missing, or is not a real folder") from None
    try:
        with contextlib.ExitStack() as stack:
            if delete:
                try:
                    stack.enter_context(tape_lock(root))
                except TapeLocked as e:
                    raise PruneRefused(e.codes, e.detail) from None
            return _run(root_fd, bucket, retention, now, delete, stack, store, deadline, clock, sleep, on_session)
    finally:
        os.close(root_fd)


def _run(
    root_fd: int,
    bucket: str,
    retention: int,
    now: dt.datetime,
    delete: bool,
    stack: contextlib.ExitStack,
    store: Remote | None,
    deadline: float | None = None,
    clock: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
    on_session: Callable[[Verdict], None] | None = None,
) -> Outcome:
    for fixed in (RECEIPTS, PRUNING):
        if _lstat(fixed, root_fd) is not None and not _is_dir(fixed, root_fd):
            raise PruneRefused("TAPE_ROOT_NOT_A_FOLDER", "a working folder under the tape root is not a folder")
    if delete and _lstat(PRUNING, root_fd) is None:
        try:
            os.mkdir(PRUNING, dir_fd=root_fd)
        except OSError:
            raise PruneRefused("TAPE_ROOT_NOT_A_FOLDER", "the holding folder cannot be created") from None
    fds: dict[str, int | None] = {}
    for fixed in (RECEIPTS, PRUNING):
        fd = fds[fixed] = _open_dir(fixed, root_fd)
        if fd is not None:
            stack.callback(os.close, fd)
    pruning_fd = fds[PRUNING]
    unreadable = PruneRefused("TAPE_PRUNING_UNREADABLE", "the holding folder cannot be opened or listed")
    if pruning_fd is None and _lstat(PRUNING, root_fd) is not None:
        raise unreadable  # what it holds is unknown: no record may be made to say `pruned`
    try:
        held = [n for n in _names(pruning_fd) if is_session(n)] if pruning_fd is not None else []
    except OSError:
        raise unreadable from None
    if pruning_fd is not None and _device(pruning_fd) != _device(root_fd):
        raise PruneRefused("TAPE_PRUNING_OTHER_DEVICE", "the holding folder is not on the tape root's device")
    dated = [n for n in _names(root_fd) if is_session(n)]
    ctx = _Run(
        root_fd=root_fd,
        pruning_fd=pruning_fd,
        receipts_fd=fds[RECEIPTS],
        bucket=bucket,
        stamp=now.astimezone(dt.UTC).isoformat(timespec="seconds"),
        cutoff=now - dt.timedelta(days=retention),
        delete=delete,
        store=store,
        real=[n for n in dated if _is_dir(n, root_fd)],
        held=held,
        deadline=deadline,
        clock=clock,
        sleep=sleep,
    )
    ctx.sealed = {s: _sealed(s, root_fd) for s in ctx.real}
    out = Outcome()

    def decided(v: Verdict) -> None:
        out.sessions.append(v)
        if on_session is not None:
            on_session(v)

    if delete:
        ctx.reconcile()
    for session in ctx.held:
        if ctx.out_of_time():
            decided(Verdict(session, codes=[OUT_OF_TIME], action="deferred"))
            continue
        decided(ctx.finish(session))
    protected = _protected(ctx.real, ctx.sealed, now)
    for session in dated:
        if session in ctx.real:
            decided(ctx.one(session, protected))
        else:  # a link or a file named like a session: never entered, never counted as a session
            st = _lstat(session, root_fd)
            link = st is not None and stat.S_ISLNK(st.st_mode)
            decided(Verdict(session, codes=["PRUNE_SYMLINK" if link else "PRUNE_NOT_A_FOLDER"], action="unproven"))
    done = [v for v in out.sessions if v.action == "deleted"]
    out.deleted_files, out.deleted_bytes = sum(v.files for v in done), sum(v.bytes for v in done)
    return out
