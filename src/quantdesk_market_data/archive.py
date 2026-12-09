# Ported from trading-lab-research@96b66c09 src/wt/lab/archive.py; changes: gzip JSONL sessions sealed by tape.py, bucket and credentials from qd_ secret files and QD_MD_TAPE_BUCKET, upload and verify only (prune: prune.py).
"""The tape's archive: each sealed session uploaded write-once, verified, and only then marked with a receipt.

Every object is a conditional create (`If-None-Match: *`); an object that already exists must hold the same bytes.
Every part is uploaded, the manifest last, so a bucket holding a manifest holds the whole session. Receipts are kept
in `<tape root>/receipts/<session>.json`. This module deletes nothing, on disk or in the bucket. Local session folders
are deleted only by `prune.py` (the `prune --delete` command), and only against these receipts; nothing in this
repository ever deletes from the bucket.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import time
from collections.abc import Mapping
from pathlib import Path
from typing import Any, Final, Protocol

from quantdesk_market_data.tape import MANIFEST, atomic_write, sha256_file, verify

RECEIPTS: Final = "receipts"
MAX_PART_BYTES: Final = 64 * 1024 * 1024
BUCKET_PREFIX: Final = "qd-"


class Reply(Protocol):
    status: int
    body: bytes
    etag: str | None


class Store(Protocol):
    def get(self, bucket: str, key: str) -> Reply: ...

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
    """None when the object now holds exactly `body`; otherwise why not."""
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


def upload(folder: Path, store: Store, bucket: str, deadline: float | None = None) -> dict[str, Any]:
    """Upload one sealed session; write a receipt only when every object is in place."""
    out: dict[str, Any] = {"session": folder.name, "objects": [], "problems": []}
    problems = verify(folder)
    if problems:
        return {**out, "verified": False, "problems": problems}
    names = files_of(folder)
    for name in names:
        if deadline is not None and time.monotonic() > deadline:
            out["problems"].append("deadline")
            break
        path = folder / name
        if path.stat().st_size > MAX_PART_BYTES:
            out["problems"].append(f"{name} too large")
            break
        body = path.read_bytes()
        why = put_once(store, bucket, key_of(folder.name, name), body)
        if why:
            out["problems"].append(why)
            break
        out["objects"].append({"key": key_of(folder.name, name), "sha256": _sha(body), "bytes": len(body)})
    out["verified"] = not out["problems"] and len(out["objects"]) == len(names)
    if out["verified"]:
        out.update(
            manifest_sha256=sha256_file(folder / MANIFEST),
            bucket=bucket,
            uploaded_at=dt.datetime.now(dt.UTC).isoformat(timespec="seconds"),
        )
        rp = receipt_path(folder.parent, folder.name)
        rp.parent.mkdir(exist_ok=True)
        atomic_write(rp, (json.dumps(out, indent=2, sort_keys=True) + "\n").encode("utf-8"))
    return out


def upload_all(root: Path, store: Store, bucket: str, deadline: float | None = None) -> list[dict[str, Any]]:
    """Every sealed session without a receipt for this bucket. One bad session never stops the others, and a
    session whose folder vanished after it was listed is reported `skipped`, not failed."""
    out = []
    for f in sealed(root):
        try:  # a session listed a moment ago may be gone (removed from local disk since): skip it, go on
            if not (f / MANIFEST).exists():
                raise FileNotFoundError
            if receipt_ok(f, bucket):
                continue
        except (FileNotFoundError, NotADirectoryError):  # any other error is not a vanished folder: it is raised
            out.append({"session": f.name, "verified": False, "skipped": True, "problems": ["session folder gone"]})
            continue
        try:
            out.append(upload(f, store, bucket, deadline))
        except Exception as e:  # noqa: BLE001 — a network or disk error on one session: the next run retries
            out.append({"session": f.name, "verified": False, "problems": [f"error {e.__class__.__name__}"]})
    return out
