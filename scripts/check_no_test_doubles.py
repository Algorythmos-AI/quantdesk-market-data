"""Fail when shipped code holds a test double (brief rule 1).

    python scripts/check_no_test_doubles.py ROOT [ROOT ...]

Each ROOT is a folder that ships (the package in the image, or src/ in a checkout). It fails on any folder named
`tests` or `test`, and on any file or folder whose name contains fake, stub, shadow or sim (any case). Standard
library only, so CI can run it inside the image with the image's own interpreter.
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

FORBIDDEN = re.compile(r"fake|stub|shadow|sim", re.IGNORECASE)
TEST_DIRS = frozenset({"tests", "test"})


def offenders(root: Path) -> list[str]:
    if not root.is_dir():
        return [f"{root}: not a folder"]
    out = []
    for p in sorted(root.rglob("*")):
        rel = p.relative_to(root)
        if p.is_dir() and p.name in TEST_DIRS:
            out.append(f"{rel}: a test folder")
        elif FORBIDDEN.search(p.stem if p.is_file() else p.name) and p.suffix not in {".pyc"}:
            out.append(f"{rel}: a test-double name")
    return out


def main(argv: list[str]) -> int:
    if not argv:
        print("usage: check_no_test_doubles.py ROOT [ROOT ...]", file=sys.stderr)
        return 2
    problems = [f"{r}/{o}" for r in argv for o in offenders(Path(r))]
    for p in problems:
        print(f"test double in shipped code: {p}", file=sys.stderr)
    if not problems:
        print("no test doubles in shipped code")
    return 1 if problems else 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
