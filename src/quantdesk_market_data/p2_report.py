"""`p2-report --day YYYY-MM-DD`: the numbers and codes the P2 session record is filled from. Output is `key=value`
lines of counts, percentages, HTTP statuses and reason codes: never a symbol, a price, a headline or an account.

Sources, all under the data directory: the per-day ledger the service writes (`p2/<day>.jsonl`: heartbeats with the
stream states, REST 429s, entitlement probes), the 06:30 probe job's `entitlement/<day>.json`, and the tape folders
`tape/<day>` (17:00 the evening before to 17:00) and `tape/<day+1>` (17:00 to 20:00). Day = New York date.

Tape rows come from the sealed manifest, never from reading the parts again: `seal` counts every part's rows once
(gunzip, raising on a bad part) and records each part's sha256 and size beside the count. The report checks that the
folder holds exactly the manifest's parts at the manifest's sizes and that the per-part rows add up to the manifest's
total; then the counts are exact. Anything else prints `rows=unknown` with a reason code, never a number:
`NOT_SEALED` (no manifest yet: the day's last folder seals at 17:00 the day after), `MANIFEST_UNREADABLE`,
`MANIFEST_INCOMPLETE`, `MANIFEST_PART_INCOMPLETE`, `MANIFEST_FEED_UNKNOWN`, `MANIFEST_FILES_DIFFER` (a part missing,
extra or of another size, as after a partial prune) and `MANIFEST_SUM_DIFFERS`. `unknown_rows` lists those lines, and
the command then exits 3: a report with an uncounted day is not final."""

from __future__ import annotations

import contextlib
import datetime as dt
import itertools
import json
from pathlib import Path
from typing import Any

from quantdesk_market_data import ledger
from quantdesk_market_data.tape import MANIFEST, dropped_path

FEEDS = ("sip", "opra")
WINDOW_MINUTES = 960  # the fixed 04:00-20:00 window, one heartbeat a minute


def _tape(root: Path, session: str) -> list[str]:
    folder = root / session
    if not folder.is_dir():  # no part ever written (the disk latch, say) or pruned: its drops still show
        try:  # the prune's record: a session it removed from local disk is pruned, not missing
            rec = json.loads((root / "receipts" / f"{session}.pruned.json").read_text(encoding="utf-8"))
        except (OSError, ValueError):
            rec = None
        if isinstance(rec, dict) and rec.get("state") == "pruned":
            out = [f"tape session={session} present=no pruned=yes files={rec.get('files')} bytes={rec.get('bytes')}"]
        elif isinstance(rec, dict) and rec.get("state") == "partial":  # held by the prune, not finished
            done = f"unlinked_files={rec.get('files')} unlinked_bytes={rec.get('bytes')}"
            word = "held" if rec.get("files") == 0 else "partial"  # held: nothing unlinked, the session is whole
            out = [f"tape session={session} present=no {word}=yes {done}"]
        else:
            out = [f"tape session={session} present=no"]
        if dropped_path(root, session).exists():
            out.append(_dropped(root, session, None))
        return out
    sealed = (folder / MANIFEST).exists()
    man: Any = None
    if sealed:
        try:
            man = json.loads((folder / MANIFEST).read_text(encoding="utf-8"))
        except (OSError, ValueError):
            man = None
    out = [f"tape session={session} present=yes sealed={'yes' if sealed else 'no'}"]
    if sealed:
        total = man.get("rows") if isinstance(man, dict) else None
        cal = man.get("calendar", "unknown") if isinstance(man, dict) else "unknown"
        out.append(f"tape session={session} calendar={cal} rows={total if _count(total) else 'unknown'}")
    out.append(_dropped(root, session, man if isinstance(man, dict) else None))
    counts, why = _manifest_counts(folder, man) if sealed else (None, "NOT_SEALED")
    for feed in FEEDS:
        if counts is not None:
            parts, size, rows = counts[feed]
            out.append(f"tape session={session} feed={feed} parts={parts} bytes={size} rows={rows}")
            continue
        files = sorted(folder.glob(f"{feed}-*.jsonl.gz"))
        size = 0
        for p in files:
            with contextlib.suppress(OSError):  # gone since it was listed
                size += p.stat().st_size
        out.append(f"tape session={session} feed={feed} parts={len(files)} bytes={size} rows=unknown reason={why}")
    return out


def _count(v: Any) -> bool:
    return isinstance(v, int) and not isinstance(v, bool) and v >= 0


def _manifest_counts(folder: Path, man: Any) -> tuple[dict[str, tuple[int, int, int]] | None, str | None]:
    """(parts, bytes, rows) per feed from a sealed manifest whose parts are exactly the folder's files, or None and the
    reason code it cannot be used. The rows were counted at the seal; nothing here counts or guesses them."""
    if not isinstance(man, dict):
        return None, "MANIFEST_UNREADABLE"
    parts, total = man.get("parts"), man.get("rows")
    if not isinstance(parts, list) or not _count(total):
        return None, "MANIFEST_INCOMPLETE"
    listed: dict[str, tuple[int, int]] = {}
    for p in parts:
        if not (
            isinstance(p, dict) and isinstance(p.get("file"), str) and _count(p.get("rows")) and _count(p.get("bytes"))
        ):
            return None, "MANIFEST_PART_INCOMPLETE"
        listed[p["file"]] = (p["bytes"], p["rows"])
    out = {feed: [0, 0, 0] for feed in FEEDS}
    for name, (size, rows) in listed.items():
        feed = name.split("-", 1)[0]
        if feed not in out:
            return None, "MANIFEST_FEED_UNKNOWN"
        out[feed][0] += 1
        out[feed][1] += size
        out[feed][2] += rows
    if sum(v[2] for v in out.values()) != total:
        return None, "MANIFEST_SUM_DIFFERS"
    on_disk = {p.name: p for p in folder.glob("*.jsonl.gz")}
    if set(on_disk) != set(listed):
        return None, "MANIFEST_FILES_DIFFER"
    for name, p in on_disk.items():
        try:
            if p.stat().st_size != listed[name][0]:
                return None, "MANIFEST_FILES_DIFFER"
        except OSError:  # gone since it was listed
            return None, "MANIFEST_FILES_DIFFER"
    return {k: (v[0], v[1], v[2]) for k, v in out.items()}, None


def unknown_rows(lines: list[str]) -> list[str]:
    """The report's tape lines whose rows could not be counted (see the module's docstring)."""
    return [x for x in lines if x.startswith("tape session=") and " rows=unknown" in x]


DROP_CAUSES = ("late", "write", "stop", "disk", "backlog")
DROP_KEYS = tuple(f"{c}_dropped" for c in DROP_CAUSES)


def _dropped(root: Path, session: str, man: Any) -> str:
    """Rows of the session the service dropped, per cause the larger of the manifest's `dropped_rows` and the dropped
    file (which goes on counting after the seal): a session with any is never complete. A manifest without
    `dropped_rows` was sealed before drops were counted: unknown, unless the file shows drops."""
    sealed = isinstance(man, dict)
    m = man.get("dropped_rows") if sealed else None
    m = m if isinstance(m, dict) else {}
    try:  # rows can be counted after the seal (late rows of a session sealed meanwhile): the file can be ahead
        f = json.loads(dropped_path(root, session).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        f = None
    f = f if isinstance(f, dict) else {}
    counts = {c: max(_int(m.get(c)), _int(f.get(c))) for c in DROP_CAUSES}
    if any(counts.values()):
        complete = "no"
    elif sealed and "dropped_rows" not in man:
        complete = "unknown"
    else:
        complete = "yes"
    return f"tape session={session}" + "".join(f" dropped_{c}={n}" for c, n in counts.items()) + f" complete={complete}"


def report(data_dir: Path, day: dt.date) -> list[str]:
    rows = ledger.read(data_dir / "p2", day)
    hb = [r for r in rows if r.get("k") == "hb"]
    out = [f"p2-report day={day.isoformat()}"]
    # entitlement
    try:
        job = json.loads((data_dir / "entitlement" / f"{day.isoformat()}.json").read_text(encoding="utf-8"))
        for feed in FEEDS:
            r = job.get(feed) or {}
            out.append(f"entitlement job feed={feed} status={r.get('status')} code={r.get('code')}")
    except (OSError, ValueError, AttributeError):
        out.append("entitlement job present=no")
    ent = [r for r in rows if r.get("k") == "ent"]
    bad = sum(1 for r in ent if r.get("sip") != 200 or r.get("opra") != 200)
    last = ent[-1] if ent else {}
    out.append(
        f"entitlement service probes={len(ent)} not_200={bad} last_sip={last.get('sip')} last_opra={last.get('opra')}"
    )
    # calendar mode and streams, from the heartbeat ticks inside the window
    modes = {m: sum(1 for r in hb if r.get("cal") == m) for m in ("degraded", "ok")}
    out.append(f"calendar ticks_degraded={modes['degraded']} ticks_ok={modes['ok']}")
    inside = [r for r in hb if r.get("iw") == 1]
    expected = max([int(r.get("wm") or 0) for r in inside], default=WINDOW_MINUTES) or WINDOW_MINUTES
    for feed in FEEDS:
        up = sum(1 for r in inside if (r.get("c") or {}).get(f"stream_{feed}") == "ok")
        pct = round(100 * up / expected, 1)
        out.append(
            f"stream feed={feed} window_minutes={expected} ticks_in_window={len(inside)} ticks_up={up} uptime_pct={pct}"
        )
    # tape
    for i in (0, 1):
        out += _tape(data_dir / "tape", (day + dt.timedelta(days=i)).isoformat())
    out.append(f"rest_429 count={sum(1 for r in rows if r.get('k') == '429')}")
    delivered = sum(1 for r in hb if r.get("ok"))
    codes = sorted({str(r.get("code")) for r in hb if not r.get("ok")})
    out.append(
        f"heartbeat delivered={delivered} failed={len(hb) - delivered} failure_codes={','.join(codes) or 'none'}"
    )
    # event-loop lag and tape backpressure, from the hb rows that carry them (older ledgers have none)
    lag = [r["lag"] for r in hb if isinstance(r.get("lag"), dict)]
    if lag:
        out.append(
            f"loop_lag ticks={len(lag)} max_ms={max(_tick_max(x) for x in lag)}"
            f" p99_ms={_int(lag[-1].get('p99_ms'))} over_500ms={_over_per_tick(lag)}"
            f" tick_max_ms_over_500={sum(1 for x in lag if _int(x.get('tick_max_ms')) > 500)}"
        )
    else:
        out.append("loop_lag ticks=0")
    tape = [r["tape"] for r in hb if isinstance(r.get("tape"), dict)]
    if tape:
        out.append(
            f"tape_writer inline_flushes={max(_int(x.get('inline')) for x in tape)}"
            f" pending_rows_max={max(_int(x.get('pending')) for x in tape)}"
            f" writer_errors={max(_int(x.get('errors')) for x in tape)}"
        )
        drops = {k: max(_int(x.get(k)) for x in tape) for k in DROP_KEYS}
        out.append(
            f"tape_drops held_rows_max={max(_int(x.get('held')) for x in tape)}"
            + "".join(f" {k}={v}" for k, v in drops.items())
            + f" flag={'DROPPED' if any(drops.values()) else 'none'}"
        )
    if hb:
        lost = max(_int(r.get("ldrop")) for r in hb)  # a running count: the largest is the day's loss
        out.append(f"ledger_drops max={lost} flag={'LOST' if lost else 'none'}")
    return out


def _tick_max(x: dict[str, Any]) -> int:
    """The worst wake of one tick. Rows from before `tick_max_ms` only have the running max since process start."""
    return _int(x.get("tick_max_ms")) if "tick_max_ms" in x else _int(x.get("max_ms"))


FRESH_SAMPLES = 90  # the monitor samples once a second and the heartbeat ticks once a minute: ~60 samples a tick


def _over_per_tick(lag: list[dict[str, Any]]) -> int:
    """Wakes over 500 ms inside the day. `over` runs from process start, so the day's figure is the sum of each tick's
    rise; a fall in `over` or in the sample count `n` is a new process, whose first row counts whole. The day's first
    row is the baseline (what the process counted before the day began is not the day's), unless its `n` shows the
    process started within about a tick, when it counts whole. Rows without `n` (older ledgers) can show a restart
    only by a fall in `over`. `p99_ms` stays the last row's: since the latest process start, not the day's."""
    if not lag:
        return 0
    first = lag[0]
    total = _int(first.get("over")) if "n" in first and _int(first.get("n")) <= FRESH_SAMPLES else 0
    for prev, cur in itertools.pairwise(lag):
        p_over, c_over = _int(prev.get("over")), _int(cur.get("over"))
        restarted = c_over < p_over or ("n" in cur and "n" in prev and _int(cur.get("n")) < _int(prev.get("n")))
        total += c_over if restarted else c_over - p_over
    return total


def _int(v: Any) -> int:
    try:
        return int(v or 0)
    except (TypeError, ValueError):
        return 0
