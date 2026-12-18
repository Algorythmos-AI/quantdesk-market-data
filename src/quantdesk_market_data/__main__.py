"""Entry points.

python -m quantdesk_market_data serve      the service: streams, REST, HTTP API, tape (the container's command)
python -m quantdesk_market_data probe      the entitlement probe job (06:30 NY): REST only, never a stream
python -m quantdesk_market_data archive    the tape archive job (17:00 NY): seal due sessions, upload, verify
python -m quantdesk_market_data healthcheck   the image HEALTHCHECK: GET /health on this container
python -m quantdesk_market_data live       the liveness job (every 5 min): GET /health on the service, then ping
python -m quantdesk_market_data p2-report --day YYYY-MM-DD   numbers and codes for the P2 session record
python -m quantdesk_market_data prune [--delete]   list the tape sessions past retention whose every file has a
                                                   verified upload receipt; with --delete (the 22:30 job), confirm
                                                   each file in the bucket, then remove them from local disk
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import datetime as dt
import json
import logging
import re
import signal
import sys
import time
import urllib.error
import urllib.request
from collections.abc import Awaitable, Callable, Mapping, Sequence
from pathlib import Path
from typing import Any, Final

import httpx
from quantdesk_core.alerts import Alerts, Pager
from quantdesk_core.config import SECRETS_DIR
from quantdesk_core.errors import FailClosedError
from quantdesk_core.sanitise import day as page_day

from quantdesk_market_data import logs, pings
from quantdesk_market_data.archive import MAX_WORKERS, WORKERS, bucket_of, sealed, upload_all
from quantdesk_market_data.budget import RateBudget
from quantdesk_market_data.entitlement import EntitlementGate
from quantdesk_market_data.errors import PruneRefused, TapeLocked
from quantdesk_market_data.p2_report import drop_counts
from quantdesk_market_data.p2_report import report as p2_report
from quantdesk_market_data.pages import DatedPages, Pages, page, recovered
from quantdesk_market_data.prune import PRUNE_BUDGET_S, PRUNE_MARGIN_S, Remote, Verdict, retention_days
from quantdesk_market_data.prune import run as run_prune
from quantdesk_market_data.r2 import R2
from quantdesk_market_data.rest import DataRest, DataSecrets
from quantdesk_market_data.settings import Settings
from quantdesk_market_data.tape import MANIFEST, STOP_BUDGET_S, TapeRecorder, atomic_write
from quantdesk_market_data.tapelock import tape_lock


def _pager(settings: Settings, secrets_dir: Path) -> Pages | None:
    try:
        return DatedPages(Pager(Alerts.from_secrets(settings.alerts_root, secrets_dir, proxy=settings.proxy_url)))
    except FailClosedError:
        # no usable Telegram bot token or chat id (Pushover alone is never enough): the service still runs, and says so
        # in its health and logs
        return None


SHUTDOWN_HTTP_S: Final = 3  # open HTTP requests get this long after SIGTERM: the tape needs the rest of the grace


async def serve_then_stop(config: Any, stop: Callable[[float], Awaitable[None]]) -> int:
    """Serve HTTP until SIGTERM (or SIGINT), then `await stop(stop_by)`, `stop_by` being the first signal's monotonic
    time plus `STOP_BUDGET_S`, and return 0.

    uvicorn's `Server` raises the captured signal again once `serve()` returns, with the default handlers back: the
    process would die there, before any shutdown code ran, and every row the tape still buffered would be lost
    uncounted. So the signal is recorded, not raised again, and further SIGTERMs are ignored while `stop` runs (the
    container's SIGKILL after its grace still ends it)."""
    import uvicorn

    signalled: list[float] = []

    class _Server(uvicorn.Server):
        def handle_exit(self, sig: int, frame: Any) -> None:
            if not signalled:
                signalled.append(time.monotonic())  # the stop grace runs from the first signal
            super().handle_exit(sig, frame)
            self._captured_signals.clear()  # never raised again after serve(): the shutdown below must run

    server = _Server(config)
    try:
        await server.serve()
    finally:
        previous = signal.signal(signal.SIGTERM, signal.SIG_IGN)  # a second SIGTERM must not cut the stop short
        try:
            await stop((signalled[0] if signalled else time.monotonic()) + STOP_BUDGET_S)
        finally:
            signal.signal(signal.SIGTERM, previous)
    return 0


async def _serve(settings: Settings, secrets_dir: Path) -> int:
    import uvicorn

    from quantdesk_market_data.api import make_app
    from quantdesk_market_data.service import build

    log = logs.setup()
    pages: Pages | None = _pager(settings, secrets_dir)
    if pages is None:
        log.warning("no pager: pages cannot be sent")
    svc = build(settings, secrets_dir, pages)
    await svc.start()
    config = uvicorn.Config(
        make_app(svc),
        host=settings.host,
        port=settings.port,
        log_config=None,
        timeout_graceful_shutdown=SHUTDOWN_HTTP_S,
    )
    # everything, the tape's last parts included, is done STOP_BUDGET_S after the signal (the grace is 30 s)
    return await serve_then_stop(config, lambda by: svc.stop(stop_by=by))


async def _probe(settings: Settings, secrets_dir: Path) -> int:
    log = logs.setup()
    pages = _pager(settings, secrets_dir)
    secrets = DataSecrets.load(secrets_dir)
    rest = DataRest(
        secrets.qd_data_key_id,
        secrets.qd_data_secret_key,
        RateBudget(settings.budget_per_min, pages=pages),
        pages=pages,
    )
    gate = EntitlementGate(rest, pages)
    try:
        ok = await gate.probe()
    finally:
        await rest.aclose()
    doc = gate.as_json()
    out = settings.data_dir / "entitlement"
    out.mkdir(parents=True, exist_ok=True)
    atomic_write(out / f"{dt.datetime.now(dt.UTC):%Y-%m-%d}.json", (json.dumps(doc, indent=2) + "\n").encode())
    log.info("entitlement probe", extra={"ok": ok})
    if ok:
        recovered(pages, "md-entitlement-job", "ENTITLEMENT_PROBE_FAILED")
    else:
        page(pages, "md-entitlement-job", "ENTITLEMENT_PROBE_FAILED", 5)
    time.sleep(2 if pages is not None else 0)  # let the pager's thread send before the process exits
    return 0 if ok else 1


def _archive(settings: Settings, secrets_dir: Path, store: object | None = None) -> int:
    """Seal and upload under the tape lock (`tapelock.py`), so no prune runs meanwhile. 2 when another run holds it
    or it cannot be taken. On a read-only file system no lock file can be created and no prune can run either (a
    prune renames folders): the job then runs without the lock, as it did before there was one."""
    if not settings.tape_root.is_dir():
        return _archive_locked(settings, secrets_dir, store)  # no tape yet: nothing to lock, nothing to upload
    with contextlib.ExitStack() as stack:
        try:
            stack.enter_context(tape_lock(settings.tape_root))
        except TapeLocked as e:
            if not e.read_only:
                logs.setup().error("archive refused", extra={"codes": ",".join(e.codes)})
                pages = _pager(settings, secrets_dir)  # an overlapped run is never skipped silently
                page(pages, "md-archive-locked", e.codes[0] if e.codes else "TAPE_LOCKED", 4)
                time.sleep(2 if pages is not None else 0)
                return 2
        return _archive_locked(settings, secrets_dir, store)


# The archive stops starting work 600 s inside the unit's time limit, so that it ends cleanly. The unit passes that
# limit in as QD_JOB_TIMEOUT_S (jobs.yaml `tape-archive` timeout_s, rendered as RuntimeMaxSec). ARCHIVE_DEADLINE_S is
# the most this job is written for (timeout_s 7200 less the margin; test_config pins the relation): room for two
# ~5 GiB sessions at about 17 minutes each. Without a readable limit the job assumes the 1800 s unit it ran under
# before, whichever of the market-data image and the infra units is deployed first. A session cut short is resumed.
ARCHIVE_DEADLINE_S: Final = 7200.0 - 600.0
ARCHIVE_MARGIN_S: Final = 600
ARCHIVE_DEADLINE_UNSET_S: Final = 1800.0 - 600.0
_TIMEOUT_S: Final = re.compile(r"[1-9][0-9]{0,5}")


def archive_deadline_s(env: Mapping[str, str]) -> float:
    """Seconds from the start of the run to the archive's deadline: min(ARCHIVE_DEADLINE_S, QD_JOB_TIMEOUT_S - 600),
    or 1200 when the limit is absent, not plain digits, or leaves nothing after the margin."""
    raw = env.get("QD_JOB_TIMEOUT_S", "")
    if not _TIMEOUT_S.fullmatch(raw) or int(raw) <= ARCHIVE_MARGIN_S:
        return ARCHIVE_DEADLINE_UNSET_S
    return min(ARCHIVE_DEADLINE_S, float(int(raw) - ARCHIVE_MARGIN_S))


_WORKERS_RAW: Final = re.compile(r"[1-9][0-9]?")


def archive_workers(env: Mapping[str, str]) -> int:
    """The archive's parts in flight at once: `QD_MD_ARCHIVE_WORKERS` when it is plain digits from 1 to MAX_WORKERS,
    otherwise WORKERS."""
    raw = env.get("QD_MD_ARCHIVE_WORKERS", "")
    return int(raw) if _WORKERS_RAW.fullmatch(raw) and int(raw) <= MAX_WORKERS else WORKERS


def _archive_problem_lines(log: logging.Logger, results: list[dict[str, Any]]) -> None:
    """One `archive_problem` line per failed session: its date, the code, the index of the object that stopped it and
    the part counts. Never a key, a path, a host or the text of a remote's answer (a transport error: its class)."""
    for r in results:
        if r["verified"] or r.get("skipped") or r.get("attempted") is False:
            continue
        log.error(
            "archive_problem",
            extra={
                "session": r["session"],
                "code": r.get("code", "error"),
                "index": r.get("index", 0),
                "uploaded": r.get("parts_uploaded", 0),
                "skipped": r.get("parts_present", 0),
                "total": r.get("parts_total", 0),
                **({"exc": r["exc"]} if r.get("exc") else {}),
            },
        )
    left = [r["session"] for r in results if r.get("attempted") is False]
    if left:
        log.error("archive_problem", extra={"code": "deadline", "not_attempted": ",".join(left)})


def _archive_pages(bad: list[dict[str, Any]], root: Path) -> bool:
    """Whether a run's failures page. Any failure but the deadline does. A session the deadline left (not attempted,
    or cut short) pages only when it is not the newest sealed session: then it was already due at an earlier
    night's run, so this is its second night at least (sessions go oldest first). The newest one alone is logged."""
    newest = max((f.name for f in sealed(root)), default="")
    return any(r.get("code") != "deadline" or r["session"] != newest for r in bad)


def _completeness_page(pages: Pages | None, root: Path) -> list[str]:
    """After the seal (17:00 New York: the next morning in Sydney), the newest sealed session either is complete or
    pages `TAPE_SESSION_INCOMPLETE` with its date and the cause that dropped the most rows (`backlog`: the writer did
    not keep up; `write`: the disk refused parts; `stop`: rows still held at a stop; `late`: rows after the seal;
    `disk`: the disk-low latch). A complete session resolves it. Returns the page's words ([] for none)."""
    try:
        newest = max((f.name for f in sealed(root)), default="")
        man = json.loads((root / newest / MANIFEST).read_text(encoding="utf-8")) if newest else None
    except (OSError, ValueError):
        newest, man = "", None
    if not newest:
        return []
    counts = drop_counts(root, newest, man)
    if not any(counts.values()):
        recovered(pages, "md-tape-incomplete", "TAPE_SESSION_INCOMPLETE")
        return []
    cause = max(counts, key=lambda c: counts[c])
    words = [page_day(newest), cause]
    logs.setup().error(
        "tape session incomplete", extra={"session": newest, **{f"{c}_dropped": n for c, n in counts.items()}}
    )
    page(pages, "md-tape-incomplete", "TAPE_SESSION_INCOMPLETE", 4, " ".join(words))
    return words


def _archive_locked(settings: Settings, secrets_dir: Path, store: object | None = None) -> int:
    import os

    deadline = time.monotonic() + archive_deadline_s(os.environ)  # from the start: sealing hashes too
    log = logs.setup()
    pages = _pager(settings, secrets_dir)
    recovered(pages, "md-archive-locked", "ARCHIVE_LOCKED")  # this run went ahead: an earlier refusal is over
    rec = TapeRecorder(settings.tape_root, pages=pages)
    rec.seal_due(dt.datetime.now(dt.UTC), grace_s=120.0)
    _completeness_page(pages, settings.tape_root)
    try:
        bucket = bucket_of({"QD_MD_TAPE_BUCKET": settings.tape_bucket or os.environ.get("QD_MD_TAPE_BUCKET", "")})
        s = store or R2.from_secrets(secrets_dir)
    except (ValueError, FailClosedError):
        page(pages, "md-archive-config", "ARCHIVE_NOT_CONFIGURED", 4)
        log.error("archive not configured")
        time.sleep(2 if pages is not None else 0)
        return 2
    recovered(pages, "md-archive-config", "ARCHIVE_NOT_CONFIGURED")
    workers = archive_workers(os.environ)
    results = upload_all(settings.tape_root, s, bucket, deadline, workers=workers)  # type: ignore[arg-type]
    skipped = [r for r in results if r.get("skipped")]
    left = [r for r in results if r.get("attempted") is False]
    bad = [r for r in results if not r["verified"] and not r.get("skipped")]
    _archive_problem_lines(log, results)
    log.info(
        "archive",
        extra={
            "sessions": len(results),
            "failed": len(bad) - len(left),
            "skipped": len(skipped),
            "not_attempted": len(left),
            "workers": workers,  # what the run moved: parts sent now, their bytes, retries and seconds in upload
            "uploaded": sum(r.get("parts_uploaded", 0) for r in results),
            "sent_bytes": sum(r.get("sent_bytes", 0) for r in results),
            "retries": sum(r.get("retries", 0) for r in results),
            "seconds": round(sum(r.get("seconds", 0.0) for r in results), 1),
        },
    )
    if _archive_pages(bad, settings.tape_root):
        page(pages, "md-archive-failed", "ARCHIVE_UPLOAD_FAILED", 4)
    elif bad:  # only the newest session waits for the next run: no page, and no recovery either
        log.info("archive deferred", extra={"code": "deadline", "sessions": ",".join(r["session"] for r in bad)})
    else:
        recovered(pages, "md-archive-failed", "ARCHIVE_UPLOAD_FAILED")
    time.sleep(2 if pages is not None else 0)
    return 1 if bad else 0


def _prune(
    settings: Settings,
    delete: bool,
    now: dt.datetime | None = None,
    *,
    secrets_dir: Path = SECRETS_DIR,
    store: Remote | None = None,
) -> int:
    """List, or with `delete` remove, the local tape sessions the receipts account for (`prune.py`). The listing
    reaches no bucket and reads no secret. With `delete`, unless `QD_MD_TAPE_PRUNE_REMOTE_CHECK=0`, every file is
    first confirmed in the bucket (a listing of the session's prefix, with the archive's R2 credentials), within a
    budget (`prune_budget_s`): sessions not reached in it are left as they are (`deferred`) for the next run, and the
    run pages `md-prune-deferred`. Each session's line is logged as soon as it is decided. 0: nothing past retention
    is left unproven (deferred sessions are not unproven: they page, and the exit is 0). 1: a session past retention could not be proven or deleted (it is kept). 2: refused (no retention, no
    bucket, no R2 credentials for the check, no tape root, the tape lock held by another run); nothing was deleted.

    A deleting run (the nightly job) is never silent: a refusal pages `md-prune-refused` with its code, a session past
    retention that is kept unproven pages `md-prune-unproven` with the session's date and its code, and a run that
    ends clean resolves both (priority 4, as the archive's failures). A listing by hand never pages."""
    import os

    log = logs.setup()
    try:
        days = retention_days(settings.tape_retention_days)
        try:
            bucket = bucket_of({"QD_MD_TAPE_BUCKET": settings.tape_bucket or os.environ.get("QD_MD_TAPE_BUCKET", "")})
        except ValueError:
            raise PruneRefused("TAPE_BUCKET_UNSET", "receipts are checked against QD_MD_TAPE_BUCKET") from None
        if delete and settings.tape_prune_remote_check and store is None:
            try:
                store = R2.from_secrets(secrets_dir)
            except (ValueError, FailClosedError):
                raise PruneRefused(
                    "TAPE_PRUNE_REMOTE_UNSET", "the bucket check needs the archive's R2 credentials"
                ) from None
        out = run_prune(
            settings.tape_root,
            bucket,
            days,
            now or dt.datetime.now(dt.UTC),
            delete=delete,
            store=store if delete and settings.tape_prune_remote_check else None,
            deadline=time.monotonic() + prune_budget_s(os.environ) if delete else None,
            on_session=lambda v: log.info("tape prune session", extra=v.line()),
        )
    except PruneRefused as e:
        log.error("tape prune refused", extra={"codes": ",".join(e.codes)})
        if delete:
            pages = _pager(settings, secrets_dir)
            page(pages, "md-prune-refused", e.codes[0] if e.codes else "TAPE_PRUNE_REFUSED", 4)
            time.sleep(2 if pages is not None else 0)
        return 2
    would = [v for v in out.sessions if v.action == "would_delete"]
    log.info(
        "tape prune",
        extra={
            "mode": "delete" if delete else "list",
            "remote_check": bool(delete and settings.tape_prune_remote_check),
            "retention_days": days,
            "sessions": len(out.sessions),
            "deleted_sessions": sum(v.action == "deleted" for v in out.sessions),
            "deleted_files": out.deleted_files,
            "deleted_bytes": out.deleted_bytes,
            "listed_sessions": len(would),
            "listed_files": sum(v.files for v in would),
            "listed_bytes": sum(v.bytes for v in would),
            "unproven_sessions": len(out.unproven),
            "deferred_sessions": len(out.deferred),
        },
    )
    if delete:
        _prune_page(settings, secrets_dir, out.unproven, out.deferred)
    return 1 if out.unproven else 0


def prune_budget_s(env: Mapping[str, str]) -> float:
    """Seconds from the start of the deleting run to its deadline: QD_JOB_TIMEOUT_S - PRUNE_MARGIN_S, or
    PRUNE_BUDGET_S when the limit is absent, not plain digits, or leaves nothing after the margin."""
    raw = env.get("QD_JOB_TIMEOUT_S", "")
    if not _TIMEOUT_S.fullmatch(raw) or int(raw) <= PRUNE_MARGIN_S:
        return PRUNE_BUDGET_S
    return float(int(raw) - PRUNE_MARGIN_S)


def _prune_page(
    settings: Settings, secrets_dir: Path, unproven: list[Verdict], deferred: list[Verdict] | None = None
) -> None:
    """A deleting run that went ahead: the refusal page is over; a session kept unproven pages with its date and code
    (the first one, and how many more), otherwise that page is resolved, unless a session was deferred (out of time:
    not checked again, so an earlier unproven page stands). A deferred session pages `md-prune-deferred` (the run
    falls behind the tape); a run with none resolves it."""
    deferred = deferred or []
    pages = _pager(settings, secrets_dir)
    recovered(pages, "md-prune-refused", "TAPE_PRUNE_REFUSED")
    if unproven:
        v = unproven[0]
        more = f" and {len(unproven) - 1} more" if len(unproven) > 1 else ""
        page(pages, "md-prune-unproven", v.codes[0] if v.codes else "PRUNE_UNPROVEN", 4, f"{page_day(v.session)}{more}")
    elif not deferred:
        recovered(pages, "md-prune-unproven", "PRUNE_UNPROVEN")
    if deferred:
        v = deferred[0]
        more = f" and {len(deferred) - 1} more" if len(deferred) > 1 else ""
        page(pages, "md-prune-deferred", "PRUNE_OUT_OF_TIME", 4, f"{page_day(v.session)}{more}")
    else:
        recovered(pages, "md-prune-deferred", "PRUNE_OUT_OF_TIME")
    time.sleep(2 if pages is not None else 0)  # let the pager's thread send before the process exits


def _healthcheck(settings: Settings) -> int:
    """Liveness only: /health answered, 200 or 503. A 503 means a stream or the entitlement is down, which the service
    reports by page and in /health; restarting it would skip the 406 backoff and could make that worse."""
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{settings.port}/health", timeout=4) as r:
            return 0 if r.status in (200, 503) else 1
    except urllib.error.HTTPError as e:
        return 0 if e.code == 503 else 1
    except Exception:  # noqa: BLE001 — no answer at all is an unhealthy container
        return 1


def _live(settings: Settings) -> int:
    """The liveness job: the service answered /health with 200 (ok or degraded). `down` (503) or silence is a failure."""
    try:
        r = httpx.get(f"{settings.self_url}/health", timeout=4.0, follow_redirects=False, trust_env=False)
        return 0 if r.status_code == 200 else 1
    except httpx.HTTPError:
        return 1


def _with_ping(code: Callable[[], int], slug: str, settings: Settings, secrets_dir: Path) -> int:
    """Run a job, then ping healthchecks.io with its exit code (every exit path, a refusal included). A ping never
    changes the exit code."""
    try:
        rc = code()
    except FailClosedError as e:
        logs.setup().error("refused", extra={"codes": ",".join(e.codes)})
        rc = 2
    pings.report(pings.make(secrets_dir, settings.proxy_url), slug, rc)
    return rc


def main(argv: Sequence[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="quantdesk-market-data")
    ap.add_argument("command", choices=("serve", "probe", "archive", "healthcheck", "live", "p2-report", "prune"))
    ap.add_argument("--day", help="p2-report: the New York date, YYYY-MM-DD")
    ap.add_argument("--delete", action="store_true", help="prune: delete what the listing shows (without it: list)")
    args = ap.parse_args(argv)
    if args.delete and args.command != "prune":
        ap.error("--delete belongs to prune")
    settings = Settings.from_env()
    if args.command == "prune":
        if not args.delete:
            return _prune(settings, False, secrets_dir=SECRETS_DIR)  # a listing by hand: no ping, no page
        return _with_ping(lambda: _prune(settings, True, secrets_dir=SECRETS_DIR), pings.PRUNE, settings, SECRETS_DIR)
    if args.command == "healthcheck":
        return _healthcheck(settings)
    if args.command == "p2-report":
        try:
            day = dt.date.fromisoformat(args.day or "")
        except ValueError:
            ap.error("p2-report needs --day YYYY-MM-DD")
        print("\n".join(p2_report(settings.data_dir, day)))
        return 0
    if args.command == "live":
        return _with_ping(lambda: _live(settings), pings.LIVE, settings, SECRETS_DIR)
    if args.command == "probe":
        return _with_ping(lambda: asyncio.run(_probe(settings, SECRETS_DIR)), pings.PROBE, settings, SECRETS_DIR)
    if args.command == "archive":
        return _with_ping(lambda: _archive(settings, SECRETS_DIR), pings.ARCHIVE, settings, SECRETS_DIR)
    try:
        return asyncio.run(_serve(settings, SECRETS_DIR))
    except FailClosedError as e:
        logs.setup().error("refused", extra={"codes": ",".join(e.codes)})
        return 2


if __name__ == "__main__":
    sys.exit(main())
