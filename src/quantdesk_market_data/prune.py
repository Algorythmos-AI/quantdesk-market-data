"""The tape's prune: local session folders are deleted only when the archive's receipt accounts for every byte.

`python -m quantdesk_market_data prune` lists; `prune --delete` deletes. A session is removed only when ALL hold:

  1. it closed more than `QD_MD_TAPE_RETENTION_DAYS` days ago. The number is the owner's: there is no default, and
     the command refuses (exit 2, `TAPE_RETENTION_UNSET` or `TAPE_RETENTION_INVALID`) without a whole number >= 1;
  2. it is sealed, it is not the current session, not the newest session on disk and not the newest sealed one (the
     manifest chain's link), and no write is in flight in it (no `*.tmp`);
  3. `receipts/<session>.json` is a verified receipt for the configured bucket, and it accounts for the folder file by
     file: every part and the manifest has an object entry whose key is exactly `tape/<session>/<name>`, whose `bytes`
     is the file's size now and whose `sha256` is the file's sha256 recomputed now; the manifest lists exactly those
     parts with those hashes. The calendar mark (never uploaded) must say what the receipted manifest says. A file that
     nothing accounts for, a symlink, a folder, or one mismatch keeps the WHOLE session.

Scope: the command compares local files with the local receipt the archive job wrote after it uploaded and verified
each object. It never contacts the bucket and reads no secret.

How a session goes: a record `receipts/<session>.pruned.json` (state `pruning`) is written; the folder is moved in
one rename to `<root>/pruning/<session>` (so the tape root never holds a sealed-looking folder with files missing,
which the recorder would seal again); its files are unlinked, the manifest last; the record is rewritten (state
`pruned`). A run that died half way is finished by the next one, which checks what is left against the receipt
again. Receipts, records and the chain head are never deleted. Nothing is followed or deleted outside the tape root:
every file is opened, checked and unlinked by name through the session folder's own descriptor, never by path.
"""

from __future__ import annotations

import contextlib
import datetime as dt
import hashlib
import json
import os
import re
import stat
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Final

from quantdesk_market_data.archive import RECEIPTS, key_of
from quantdesk_market_data.errors import PruneRefused
from quantdesk_market_data.tape import DEGRADED_MARK, MANIFEST, atomic_write, session_end, session_key

PRUNING: Final = "pruning"  # <root>/pruning/<session>: a session taken out of the root, its files being unlinked
RECORD_SUFFIX: Final = ".pruned.json"
PART_SUFFIX: Final = ".jsonl.gz"
_SESSION: Final = re.compile(r"\d{4}-\d{2}-\d{2}")
_PART: Final = re.compile(r"[a-z]+-\d{4,}\.jsonl\.gz")
_SHA: Final = re.compile(r"[0-9a-f]{64}")
_DIR: Final = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
_FILE: Final = os.O_RDONLY | os.O_NOFOLLOW


def retention_days(raw: str | None) -> int:
    """The owner's retention, in whole days. No default: unset, not a whole number, or under 1 is a refusal."""
    if raw is None or not raw.strip():
        raise PruneRefused("TAPE_RETENTION_UNSET", "QD_MD_TAPE_RETENTION_DAYS is not set; there is no default")
    text = raw.strip()
    if not text.isascii() or not text.isdigit() or int(text) < 1:
        raise PruneRefused("TAPE_RETENTION_INVALID", "QD_MD_TAPE_RETENTION_DAYS must be a whole number of days >= 1")
    return int(text)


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
    action: str = "kept"

    @property
    def ok(self) -> bool:
        return not self.codes

    def keep(self, code: str) -> None:
        if code not in self.codes:
            self.codes.append(code)

    def line(self) -> dict[str, Any]:
        """The log line: the session's date, counts and bytes, reason codes. No file name, no path."""
        return {
            "session": self.session,
            "action": self.action,
            "files": self.files,
            "bytes": self.bytes,
            "codes": ",".join(self.codes),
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
        if isinstance(size, bool) or not isinstance(size, int) or size < 0 or key != key_of(session, name):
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
        if st is None:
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
        listed = (
            {p.get("file"): p.get("sha256") for p in parts if isinstance(p, dict)} if isinstance(parts, list) else None
        )
        if man is None or listed != {n: want[n][0] for n in want if n != MANIFEST}:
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


# ---- the run ----
@dataclass
class Outcome:
    sessions: list[Verdict] = field(default_factory=list)
    deleted_files: int = 0
    deleted_bytes: int = 0

    @property
    def unproven(self) -> list[Verdict]:
        """Sessions past retention that could not be deleted: no proof, or a deletion that failed."""
        return [v for v in self.sessions if v.action in ("unproven", "failed")]


def _record(root: Path, v: Verdict, bucket: str, state: str, started: str, finished: str | None) -> None:
    doc = {
        "session": v.session,
        "state": state,
        "files": v.files,
        "bytes": v.bytes,
        "manifest_sha256": v.manifest_sha256,
        "bucket": bucket,
        "started_at": started,
        "finished_at": finished,
    }
    path = root / RECEIPTS / f"{v.session}{RECORD_SUFFIX}"
    atomic_write(path, (json.dumps(doc, indent=2, sort_keys=True) + "\n").encode("utf-8"))


def _resume(root_fd: int, v: Verdict, now: str) -> tuple[Verdict, str]:
    """The totals and start time the earlier run recorded for this session, so the finished record still says what
    the whole session held; this run's own counts when there is no readable record."""
    rfd = _open_dir(RECEIPTS, root_fd)
    doc = None
    if rfd is not None:
        try:
            doc = _json(f"{v.session}{RECORD_SUFFIX}", rfd)
        finally:
            os.close(rfd)
    if doc is None or doc.get("session") != v.session:
        return v, now
    files, size, sha, started = doc.get("files"), doc.get("bytes"), doc.get("manifest_sha256"), doc.get("started_at")
    whole = Verdict(
        v.session,
        files=files if isinstance(files, int) and files >= v.files else v.files,
        bytes=size if isinstance(size, int) and size >= v.bytes else v.bytes,
        manifest_sha256=sha if isinstance(sha, str) else v.manifest_sha256,
    )
    return whole, started if isinstance(started, str) else now


def _unlink_all(folder_fd: int, parent_fd: int, v: Verdict) -> None:
    """Unlink the verified names inside the verified folder (by descriptor), then remove the empty folder."""
    for name in v.names:
        os.unlink(name, dir_fd=folder_fd)
    os.fsync(folder_fd)
    os.rmdir(v.session, dir_fd=parent_fd)
    os.fsync(parent_fd)


def _receipt(root_fd: int, session: str) -> dict[str, Any] | None:
    rfd = _open_dir(RECEIPTS, root_fd)
    if rfd is None:
        return None
    try:
        return _json(f"{session}.json", rfd)
    finally:
        os.close(rfd)


def _protected(sessions: list[str], sealed: list[str], now: dt.datetime) -> dict[str, str]:
    """The sessions no retention may touch, with why."""
    current = session_key(now)
    out = {s: "PRUNE_CURRENT_SESSION" for s in sessions if s >= current}
    for group in (sessions, sealed):
        if group:
            out.setdefault(max(group), "PRUNE_MOST_RECENT_SESSION")
    return out


def run(root: Path, bucket: str, retention: int, now: dt.datetime, *, delete: bool) -> Outcome:
    """List (or, with `delete`, remove) every session the rules allow. Raises PruneRefused when nothing may be
    decided at all: no tape root, a root or a working folder that is a symlink, a retention under one day."""
    if retention < 1:
        raise PruneRefused("TAPE_RETENTION_INVALID", "retention must be at least one day")
    try:
        root_fd = os.open(root, _DIR)
    except OSError:
        raise PruneRefused("TAPE_ROOT_NOT_A_FOLDER", "the tape root is missing, or is not a real folder") from None
    out = Outcome()
    stamp = now.astimezone(dt.UTC).isoformat(timespec="seconds")
    try:
        for fixed in (RECEIPTS, PRUNING):
            st = _lstat(fixed, root_fd)
            if st is not None and not stat.S_ISDIR(st.st_mode):
                raise PruneRefused("TAPE_ROOT_NOT_A_FOLDER", "a working folder under the tape root is not a folder")
        cutoff = now - dt.timedelta(days=retention)
        # 1. finish what an earlier run left under pruning/ (held to today's retention and to the receipt again)
        pruning_fd = _open_dir(PRUNING, root_fd)
        if pruning_fd is not None:
            try:
                for session in [n for n in _names(pruning_fd) if is_session(n)]:
                    out.sessions.append(
                        _finish(root, root_fd, pruning_fd, session, bucket, stamp, cutoff, delete=delete)
                    )
            finally:
                os.close(pruning_fd)
        # 2. the sessions in the root
        sessions = [n for n in _names(root_fd) if is_session(n)]
        sealed = [s for s in sessions if _lstat(f"{s}/{MANIFEST}", root_fd) is not None]
        protected = _protected(sessions, sealed, now)
        for session in sessions:
            out.sessions.append(
                _one(root, root_fd, session, bucket, stamp, protected.get(session), cutoff, delete=delete)
            )
    finally:
        os.close(root_fd)
    done = [v for v in out.sessions if v.action == "deleted"]
    out.deleted_files, out.deleted_bytes = sum(v.files for v in done), sum(v.bytes for v in done)
    return out


def _one(
    root: Path,
    root_fd: int,
    session: str,
    bucket: str,
    stamp: str,
    protected: str | None,
    cutoff: dt.datetime,
    *,
    delete: bool,
) -> Verdict:
    st = _lstat(session, root_fd)
    if st is None or not stat.S_ISDIR(st.st_mode):  # a symlink or a file named like a session: never entered
        v = Verdict(
            session, codes=["PRUNE_SYMLINK" if st is not None and stat.S_ISLNK(st.st_mode) else "PRUNE_NOT_A_FOLDER"]
        )
        v.action = "unproven"
        return v
    if protected is not None or session_end(session) > cutoff:
        return Verdict(session, codes=[protected or "PRUNE_WITHIN_RETENTION"])  # not read, not hashed
    folder_fd = _open_dir(session, root_fd)
    if folder_fd is None:
        return Verdict(session, codes=["PRUNE_NOT_A_FOLDER"], action="unproven")
    try:
        v = examine(folder_fd, session, _receipt(root_fd, session), bucket, leftover=False)
        if not v.ok:
            v.action = "unproven"
            return v
        if not delete:
            v.action = "would_delete"
            return v
        try:
            _record(root, v, bucket, "pruning", stamp, None)
            with contextlib.suppress(FileExistsError):
                os.mkdir(PRUNING, dir_fd=root_fd)
            pruning_fd = os.open(PRUNING, _DIR, dir_fd=root_fd)  # a symlink here raises: nothing leaves the root
            try:
                os.rename(session, session, src_dir_fd=root_fd, dst_dir_fd=pruning_fd)  # one step out of the root
                os.fsync(root_fd)
                _unlink_all(folder_fd, pruning_fd, v)
            finally:
                os.close(pruning_fd)
            _record(root, v, bucket, "pruned", stamp, stamp)
            v.action = "deleted"
        except OSError:
            v.keep("PRUNE_DELETE_FAILED")
            v.action = "failed"
        return v
    finally:
        os.close(folder_fd)


def _finish(
    root: Path,
    root_fd: int,
    pruning_fd: int,
    session: str,
    bucket: str,
    stamp: str,
    cutoff: dt.datetime,
    *,
    delete: bool,
) -> Verdict:
    """A folder an earlier run moved under pruning/ and did not finish: prove what is left, then unlink it. The
    retention is today's: if the owner has raised it since, what is left stays where it is, with a code."""
    if session_end(session) > cutoff:
        return Verdict(session, codes=["PRUNE_LEFTOVER_IN_RETENTION"], action="unproven")
    folder_fd = _open_dir(session, pruning_fd)
    if folder_fd is None:
        return Verdict(session, codes=["PRUNE_NOT_A_FOLDER"], action="unproven")
    try:
        v = examine(folder_fd, session, _receipt(root_fd, session), bucket, leftover=True)
        if not v.ok:
            v.action = "unproven"
            return v
        if not delete:
            v.action = "would_delete"
            return v
        try:
            whole, started = _resume(root_fd, v, stamp)
            _unlink_all(folder_fd, pruning_fd, v)
            _record(root, whole, bucket, "pruned", started, stamp)
            v.action = "deleted"
        except OSError:
            v.keep("PRUNE_DELETE_FAILED")
            v.action = "failed"
        return v
    finally:
        os.close(folder_fd)
