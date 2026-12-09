"""Validate jobs.yaml against quantdesk-infra's jobs.schema.json (a copy, scripts/jobs.schema.json) and this repo's rules.

    python scripts/check_jobs.py jobs.yaml

The schema is the renderer's own; here we also require project `market-data`, service `job`, arguments the image
accepts, and the jobs the plan names at their New York times (probe 06:30, archive 17:00, liveness every 5 minutes
04:00-20:00, the tape prune 22:30, after the archive, outside the session and after the evening p2-report).
"""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

import yaml
from jsonschema import Draft202012Validator

SCHEMA = Path(__file__).resolve().parent / "jobs.schema.json"
COMMANDS = {"probe", "archive", "live"}
PRUNE = ["prune", "--delete"]  # the one job with a flag: the prune that deletes (a timer has no use for the listing)
REQUIRED = {
    "entitlement-probe": ("Mon..Fri 06:30", ["probe"]),
    "tape-archive": ("Mon..Fri 17:00", ["archive"]),
    "liveness-ping": ("Mon..Fri 04..19:00/5:00", ["live"]),
    "tape-prune": ("Mon..Fri 22:30", PRUNE),
}


def problems(doc: Any) -> list[str]:
    out = [
        f"{'/'.join(map(str, e.absolute_path))}: {e.message}"
        for e in Draft202012Validator(json.loads(SCHEMA.read_text())).iter_errors(doc)
    ]
    if out:
        return out
    seen = {}
    for j in doc["jobs"]:
        seen[j["name"]] = j
        if j["project"] != "market-data" or j["service"] != "job":
            out.append(f"{j['name']}: project must be market-data and service job")
        args = j.get("args", [])
        if args != PRUNE and (not set(args) <= COMMANDS or len(args) != 1):
            out.append(f"{j['name']}: args must be exactly one of {sorted(COMMANDS)}, or {PRUNE}")
    for name, (cal, want) in REQUIRED.items():
        j = seen.get(name)
        if j is None:
            out.append(f"{name}: missing")
        elif j["calendar"] != cal or j.get("args") != want:
            out.append(f"{name}: must run '{' '.join(want)}' at '{cal}'")
    return out


def main(argv: list[str]) -> int:
    doc = yaml.safe_load(Path(argv[0]).read_text(encoding="utf-8"))
    errs = problems(doc)
    for e in errs:
        print(f"jobs.yaml: {e}", file=sys.stderr)
    if not errs:
        print("jobs.yaml ok")
    return 1 if errs else 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
