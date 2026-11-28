"""Write or check contracts/contracts.lock.json: the sha256 of every contract file and of the bundle.

    python scripts/contracts_hash.py --write [DIR]   # after changing a schema, in the same commit
    python scripts/contracts_hash.py --check [DIR]   # CI: exit 1 on any drift, missing or extra file

Standard library only, so a consumer repo can copy this file next to its vendored bundle and run the same check.
The bundle digest is the sha256 of the sorted "<name>  <sha256>" lines, so one value pins the whole set.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from pathlib import Path

LOCK_NAME = "contracts.lock.json"
DEFAULT_DIR = Path(__file__).resolve().parent.parent / "contracts"


def file_hashes(directory: Path) -> dict[str, str]:
    """sha256 of every *.schema.json file directly in `directory`, by file name."""
    return {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted(directory.glob("*.schema.json"))}


def bundle_digest(files: dict[str, str]) -> str:
    lines = "".join(f"{name}  {digest}\n" for name, digest in sorted(files.items()))
    return hashlib.sha256(lines.encode("utf-8")).hexdigest()


def build_lock(directory: Path) -> dict[str, object]:
    files = file_hashes(directory)
    if not files:
        raise SystemExit(f"no *.schema.json files in {directory}")
    return {"algorithm": "sha256", "bundle_sha256": bundle_digest(files), "files": files}


def render(lock: dict[str, object]) -> str:
    return json.dumps(lock, indent=2, sort_keys=True) + "\n"


def drift(directory: Path) -> list[str]:
    """Every difference between the files on disk and the lock. Empty when they agree."""
    lock_path = directory / LOCK_NAME
    try:
        lock = json.loads(lock_path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as e:
        return [f"{LOCK_NAME} unreadable ({e.__class__.__name__})"]
    if not isinstance(lock, dict) or not isinstance(lock.get("files"), dict):
        return [f"{LOCK_NAME} is not a lock file"]
    want: dict[str, str] = lock["files"]
    have = file_hashes(directory)
    out = [f"{n}: not in the lock" for n in sorted(have.keys() - want.keys())]
    out += [f"{n}: in the lock but missing" for n in sorted(want.keys() - have.keys())]
    out += [f"{n}: sha256 differs from the lock" for n in sorted(have.keys() & want.keys()) if have[n] != want[n]]
    if lock.get("bundle_sha256") != bundle_digest(want):
        out.append("bundle_sha256 does not match the lock's own file list")
    return out


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    mode = ap.add_mutually_exclusive_group(required=True)
    mode.add_argument("--write", action="store_true")
    mode.add_argument("--check", action="store_true")
    ap.add_argument("directory", nargs="?", type=Path, default=DEFAULT_DIR)
    a = ap.parse_args(argv)
    if a.write:
        (a.directory / LOCK_NAME).write_text(render(build_lock(a.directory)), encoding="utf-8")
        print(f"wrote {a.directory / LOCK_NAME}")
        return 0
    problems = drift(a.directory)
    for p in problems:
        print(f"contract drift: {p}", file=sys.stderr)
    if not problems:
        print("contracts match the lock")
    return 1 if problems else 0


if __name__ == "__main__":
    raise SystemExit(main())
