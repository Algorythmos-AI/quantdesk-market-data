"""Fail when a requirements or constraints file records a machine-local path.

    python scripts/check_requirements_paths.py [DIR]

`uv pip compile` writes the constraint file it was given into the lock's header and into every `# via` comment; a lock
compiled against a scratch file therefore carries that path. This repo compiles with the in-repo `constraints-core.txt`
(`make lock`), and CI refuses any `/private/tmp`, `/tmp/`, `/Users/`, `/home/` or `file://` in the files below.
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

LOCAL = re.compile(r"/private/|/tmp/|/Users/|/home/|/var/folders/|file://|[A-Za-z]:\\\\")
FILES = ("requirements*.txt", "requirements*.in", "constraints*.txt")


def offenders(root: Path) -> list[str]:
    out = []
    for pattern in FILES:
        for f in sorted(root.glob(pattern)):
            for n, line in enumerate(f.read_text(encoding="utf-8").splitlines(), 1):
                if LOCAL.search(line):
                    out.append(f"{f.name}:{n}: a local path")
    return out


def main(argv: list[str]) -> int:
    problems = offenders(Path(argv[0]) if argv else Path.cwd())
    for p in problems:
        print(p, file=sys.stderr)
    if not problems:
        print("no local paths in the requirements files")
    return 1 if problems else 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
