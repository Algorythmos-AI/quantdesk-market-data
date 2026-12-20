"""Core 0.3.1 owner roles on the shared alerts root (`/data/alerts`): the service pages as `md-service`, every job as
`md-jobs`. A process without an owner claims every lost-page marker at 60 s (core 0.3.0), so a job could take the
service's own lost priority-5 page and the service's gate would stay open. A job closes its pager at exit, and a
priority-5 page of its own that is still unsent makes it exit 1. Test values only; no network."""

from __future__ import annotations

import ast
import asyncio
import contextlib
import inspect
import json
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import httpx
import pytest
from pydantic import SecretStr
from quantdesk_core import alerts as core_alerts
from quantdesk_core.alerts import Alerts
from quantdesk_core.errors import FailClosedError
from quantdesk_core.telegram import TelegramTarget

from quantdesk_market_data import __main__ as entry
from quantdesk_market_data.pages import JOBS_ROLE, SERVICE_ROLE, DatedPages, finish_job, page
from quantdesk_market_data.settings import Settings
from tests.helpers import make_service
from tests.unit.test_tape import MemoryStore

SRC = Path(__file__).resolve().parents[2] / "src" / "quantdesk_market_data"
TARGET = TelegramTarget.of(SecretStr("4242:fake-token-for-tests-only_x"), "-1007")  # test values
OWN = core_alerts.P5_SEND_WITHIN_S + 1  # past the raising instance's own 60 s
BASE = 1_800_000_000.0


def unreachable(_r: httpx.Request) -> httpx.Response:
    """No phone can be reached: every page is retried, so every page is spooled."""
    raise httpx.ConnectError("unreachable")


def markers(root: Path) -> list[Path]:
    d = root / "spool" / ".p5"
    return sorted(d.glob("*.json")) if d.is_dir() else []


def spooled(root: Path) -> list[Path]:
    return [p for p in (root / "spool").glob("**/*.json") if ".p5" not in p.parts]


def until(pred: Callable[[], bool], seconds: float = 6.0) -> bool:
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if pred():
            return True
        time.sleep(0.02)
    return pred()


def gate_ok(svc: object) -> bool:
    return bool(svc.gate.ok)  # type: ignore[attr-defined]


def closed_by_check(pages: DatedPages, svc: object) -> bool:
    pages.check()  # what the service's pager loop does every 5 s
    return not gate_ok(svc)


class Clock:
    def __init__(self) -> None:
        self.t = BASE

    def __call__(self) -> float:
        return self.t


@contextlib.contextmanager
def real_alerts(
    monkeypatch: pytest.MonkeyPatch, clocks: list[Clock], on_build: Callable[[Alerts], None] | None = None
) -> Iterator[list[Alerts]]:
    """Core's `Alerts.from_secrets` replaced by real core `Alerts` on the unreachable transport, one clock per build
    in order, with the owner the market-data code passed (no secret is read). Yields the instances built."""
    built: list[Alerts] = []

    def build(root: Path, secrets_dir: Path = Path("/x"), base: str = "", **kw: Any) -> Alerts:
        a = Alerts(
            root,
            TARGET,
            transport=httpx.MockTransport(unreachable),
            clock=clocks[len(built)],
            owner=kw.get("owner"),
        )
        built.append(a)
        if on_build is not None:
            on_build(a)
        return a

    monkeypatch.setattr(core_alerts.Alerts, "from_secrets", staticmethod(build))
    yield built


# ---- every construction site names its role -------------------------------------------------------------------------

_BUILDERS = {"from_secrets", "for_relay", "for_relay_from_secrets"}


def _calls(node: ast.AST, fn: str = "<module>") -> Iterator[tuple[ast.Call, str]]:
    """Every call under `node` with the name of the innermost function it is in."""
    for child in ast.iter_child_nodes(node):
        inner = child.name if isinstance(child, ast.FunctionDef | ast.AsyncFunctionDef) else fn
        if isinstance(child, ast.Call):
            yield child, fn
        yield from _calls(child, inner)


def test_every_alerts_construction_in_src_names_its_owner_role() -> None:
    """A core `Alerts` built anywhere in the shipped code passes `owner=`; `_pager` takes the role with no default;
    `_serve` passes `SERVICE_ROLE` and every other caller (the jobs) `JOBS_ROLE`. A new construction site without a
    role would bring back claim-everything on the shared root."""
    sites: list[str] = []
    pager_calls: dict[str, list[str]] = {}
    for path in sorted(SRC.rglob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for call, fn in _calls(tree):
            f = call.func
            is_alerts = (
                (isinstance(f, ast.Name) and f.id == "Alerts")
                or (isinstance(f, ast.Attribute) and f.attr == "Alerts")  # `alerts_mod.Alerts(...)`
                or (
                    isinstance(f, ast.Attribute)
                    and f.attr in _BUILDERS
                    and isinstance(f.value, ast.Name | ast.Attribute)
                    and (f.value.id if isinstance(f.value, ast.Name) else f.value.attr) == "Alerts"
                )
            )
            if is_alerts:
                sites.append(f"{path.name}:{call.lineno}")
                kw = {k.arg: k.value for k in call.keywords}
                assert "owner" in kw, f"{path.name}:{call.lineno} builds Alerts without an owner"
                assert not (isinstance(kw["owner"], ast.Constant) and kw["owner"].value is None), call.lineno
            if isinstance(f, ast.Name) and f.id == "_pager":
                role = call.args[2] if len(call.args) > 2 else {k.arg: k.value for k in call.keywords}.get("owner")
                assert isinstance(role, ast.Name), f"{path.name}:{call.lineno} calls _pager without a role"
                pager_calls.setdefault(fn, []).append(role.id)
    assert sites, "no Alerts construction found: the scan is broken"
    assert inspect.signature(entry._pager).parameters["owner"].default is inspect.Parameter.empty
    assert pager_calls.pop("_serve") == ["SERVICE_ROLE"]
    assert pager_calls == {
        "_probe": ["JOBS_ROLE"],
        "_archive": ["JOBS_ROLE"],
        "_archive_locked": ["JOBS_ROLE"],
        "_prune": ["JOBS_ROLE"],
        "_prune_page": ["JOBS_ROLE"],
    }
    assert (SERVICE_ROLE, JOBS_ROLE) == ("md-service", "md-jobs")


def _functions(tree: ast.AST) -> Iterator[ast.FunctionDef | ast.AsyncFunctionDef]:
    for node in ast.walk(tree):
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef):
            yield node


def test_every_job_that_builds_a_pager_closes_it_in_a_finally() -> None:
    """Each function that builds a job's pager (`_pager(..., JOBS_ROLE)`) calls `finish_job` on it in the `finally` of
    a `try`, so the pager is closed and a lost priority-5 page fails the job on every path, an exception included."""
    tree = ast.parse((SRC / "__main__.py").read_text(encoding="utf-8"))
    checked: list[str] = []
    for fn in _functions(tree):
        builds = [
            c
            for c, where in _calls(fn, fn.name)
            if where == fn.name
            and isinstance(c.func, ast.Name)
            and c.func.id == "_pager"
            and any(isinstance(a, ast.Name) and a.id == "JOBS_ROLE" for a in c.args)
        ]
        if not builds:
            continue
        finished = [
            c
            for t in ast.walk(fn)
            if isinstance(t, ast.Try)
            for stmt in t.finalbody
            for c in ast.walk(stmt)
            if isinstance(c, ast.Call) and isinstance(c.func, ast.Name) and c.func.id == "finish_job"
        ]
        assert len(finished) == len(builds), f"{fn.name} builds a job pager it does not close in a finally"
        for c in finished:
            assert isinstance(c.args[0], ast.Name) and c.args[0].id == "pages", fn.name
        checked.append(fn.name)
    assert sorted(checked) == ["_archive", "_archive_locked", "_probe", "_prune", "_prune_page"]


def test_the_service_builds_its_alerts_as_md_service_and_each_job_entry_point_as_md_jobs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """What core is actually handed, entry point by entry point."""
    import fcntl
    import os

    from quantdesk_market_data import service as service_mod

    owners: list[object] = []

    def record(root: Path, secrets_dir: Path = Path("/x"), base: str = "", **kw: Any) -> Alerts:
        owners.append(kw.get("owner", "<none>"))
        raise FailClosedError("TELEGRAM_UNSET", "test: no pager")  # `_pager` then runs without one

    monkeypatch.setattr(core_alerts.Alerts, "from_secrets", staticmethod(record))

    def seen(run: Callable[[], object]) -> list[object]:
        owners.clear()
        with contextlib.suppress(Exception):
            run()
        return list(owners)

    class Built(Exception):
        pass

    def no_build(*_a: object) -> None:
        raise Built

    monkeypatch.setattr(service_mod, "build", no_build)
    s = Settings(data_dir=tmp_path, tape_bucket="qd-md-tape")
    assert seen(lambda: asyncio.run(entry._serve(s, tmp_path))) == [SERVICE_ROLE]
    assert seen(lambda: asyncio.run(entry._probe(s, tmp_path))) == [JOBS_ROLE]
    assert seen(lambda: entry._archive(s, tmp_path, MemoryStore())) == [JOBS_ROLE]
    (tmp_path / "tape").mkdir()
    fd = os.open(tmp_path / "tape" / "tape.lock", os.O_CREAT | os.O_RDWR, 0o600)
    fcntl.flock(fd, fcntl.LOCK_EX)
    try:  # the refusal of an overlapped archive run pages too
        assert seen(lambda: entry._archive(s, tmp_path, MemoryStore())) == [JOBS_ROLE]
    finally:
        os.close(fd)
    assert seen(lambda: entry._prune(Settings(data_dir=tmp_path), True, secrets_dir=tmp_path)) == [JOBS_ROLE]
    assert seen(lambda: entry._prune_page(s, tmp_path, [], [])) == [JOBS_ROLE]


# ---- the shared root, with core's real Alerts and Pager --------------------------------------------------------------


async def test_a_job_leaves_the_services_lost_priority_5_page_to_the_service_whose_gate_closes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The service raises a priority-5 page that no channel sends (spooled, with its 60 s marker). A job on the same
    root, 61 s later on its clock, ends (`_prune_page`, which closes its pager): it does not claim the service's
    marker, loses nothing and exits 0. Then the service's own 60 s passes: the service claims its own marker and its
    gate closes (`DatedPages.on_lost`). Each process has its own clock, so the order is fixed: without owners the job
    claims the marker first (0.3.0) and the service's gate stays open."""
    service_clock, job_clock = Clock(), Clock()
    s = Settings(data_dir=tmp_path)
    root = s.alerts_root
    with real_alerts(monkeypatch, [service_clock, job_clock]):
        pages = entry._pager(s, tmp_path, SERVICE_ROLE)
        assert isinstance(pages, DatedPages)
        svc, _, _ = make_service(tmp_path / "svc", pages=pages)  # type: ignore[arg-type]
        pages.on_lost = svc.gate.page_lost  # as `service.build` wires it
        try:
            await svc.gate.probe()
            assert gate_ok(svc)
            page(pages, "md-x", "SOME_INCIDENT", 5)
            assert until(lambda: bool(spooled(root)) and len(markers(root)) == 1)
            (marker,) = markers(root)
            assert json.loads(marker.read_text())["owner"] == SERVICE_ROLE

            job_clock.t += OWN  # the job runs past the service's 60 s; the service's own clock has not got there yet
            assert entry._prune_page(s, tmp_path, [], [], rc=0) == 0  # the job's pager closed: nothing of its own lost
            assert markers(root) == [marker]  # left for the service, its owner
            assert not list((root / "spool" / ".p5").glob("*.taken"))
            pages.check()
            assert gate_ok(svc) and pages.lost == 0

            service_clock.t += OWN  # now the service's own 60 s have passed: it claims its own marker
            assert until(lambda: closed_by_check(pages, svc))
            assert pages.lost == 1 and svc.gate.page_lost_active
            assert markers(root) == []
        finally:
            with contextlib.suppress(Exception):
                pages.close(1.0)


# ---- a job's exit -------------------------------------------------------------------------------------------------------


def _raise_unsent_p5(a: Alerts) -> None:
    """The job's own priority-5 page, sent on no channel: spooled, with its marker, inside its 60 s."""
    assert a.notify("market data", "SOME_INCIDENT", priority=5) is False


def test_a_job_that_ends_with_its_own_priority_5_page_unsent_exits_1_and_says_so_with_a_fixed_word(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """An archive run with nothing to do exits 0; the same run whose own priority-5 page is still unsent when its
    pager closes exits 1, so the host's OnFailure alert pages the owner. The log line is a fixed word with a code and
    counts, no page text. A run that already failed keeps its own code."""
    s = Settings(data_dir=tmp_path, tape_bucket="qd-md-tape")
    with real_alerts(monkeypatch, [Clock()]):
        assert entry._archive(s, tmp_path, MemoryStore()) == 0  # the same run with nothing lost

    capsys.readouterr()
    with real_alerts(monkeypatch, [Clock()], _raise_unsent_p5) as built:
        assert entry._archive(s, tmp_path, MemoryStore()) == 1
    assert built[0].owner == JOBS_ROLE and len(markers(s.alerts_root)) == 1  # left for another process after the grace
    lines = [json.loads(x) for x in capsys.readouterr().out.splitlines() if x.startswith("{")]
    (lost,) = [x for x in lines if x.get("event") == "job page lost"]
    assert lost["code"] == "JOB_PAGE_LOST" and lost["rc"] == 0
    assert "SOME_INCIDENT" not in json.dumps(lines)

    with real_alerts(monkeypatch, [Clock()], _raise_unsent_p5):
        assert entry._archive(Settings(data_dir=tmp_path), tmp_path) == 2  # not configured: still 2, not 1

    with real_alerts(monkeypatch, [Clock()], _raise_unsent_p5):  # the nightly prune's end: the same rule
        assert entry._prune_page(s, tmp_path, [], [], rc=0) == 1
    with real_alerts(monkeypatch, [Clock()]):
        assert entry._prune_page(s, tmp_path, [], [], rc=0) == 0


def test_finish_job_keeps_the_code_without_a_pager_or_a_loss_and_never_raises() -> None:
    class Closing:
        def __init__(self, err: Exception | None) -> None:
            self.err = err

        def fire(self, key: str, title: str, message: str, priority: int = 4) -> None: ...

        def resolve(self, key: str, title: str, message: str) -> None: ...

        def close(self, timeout_s: float) -> None:
            if self.err is not None:
                raise self.err

    from quantdesk_core.alerts import PageLostError

    assert finish_job(None, 0) == 0 and finish_job(None, 2) == 2
    assert finish_job(DatedPages(Closing(None)), 0) == 0
    assert finish_job(DatedPages(Closing(PageLostError())), 0) == 1
    assert finish_job(DatedPages(Closing(PageLostError())), 2) == 2
    assert finish_job(DatedPages(Closing(RuntimeError("x"))), 0) == 1  # a pager that cannot close proves nothing
    lost_earlier = DatedPages(Closing(None))
    lost_earlier.lost = 1  # a page lost mid-run (fire swallowed it): still a failed job
    assert finish_job(lost_earlier, 0) == 1
