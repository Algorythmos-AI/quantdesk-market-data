"""A lost priority-5 page (core's PageLostError) closes the gate: the service stays up and serves nothing."""

from __future__ import annotations

import asyncio
import contextlib
import datetime as dt
import json
import time
from collections.abc import Callable
from pathlib import Path

import httpx
import pytest
from pydantic import SecretStr
from quantdesk_core.alerts import Alerts, PageLostError, Pager
from quantdesk_core.telegram import TelegramTarget

from quantdesk_market_data.api import make_app
from quantdesk_market_data.errors import EntitlementError
from quantdesk_market_data.pages import DatedPages, page
from tests.helpers import data_handler, make_service


def gate_ok(svc: object) -> bool:
    return bool(svc.gate.ok)  # type: ignore[attr-defined]  # read afresh: mypy narrows a repeated attribute


class LosingPager:
    """A core Pager double: fire/resolve/check raise PageLostError when told to."""

    def __init__(self) -> None:
        self.raise_on_fire = False
        self.pending = False
        self.sent: list[str] = []

    def fire(self, key: str, title: str, message: str, priority: int = 4) -> None:
        if self.raise_on_fire:
            raise PageLostError
        self.sent.append(key)

    def resolve(self, key: str, title: str, message: str) -> None:
        if self.raise_on_fire:
            raise PageLostError

    def check(self) -> None:
        if self.pending:
            self.pending = False
            raise PageLostError


async def test_a_lost_page_closes_the_gate_and_the_service_keeps_answering_health(tmp_path: Path) -> None:
    inner = LosingPager()
    pages = DatedPages(inner)
    svc, _, _ = make_service(tmp_path, pages=pages)  # type: ignore[arg-type]
    pages.on_lost = svc.gate.page_lost
    await svc.gate.probe()
    assert gate_ok(svc)
    inner.raise_on_fire = True
    page(pages, "md-x", "SOME_INCIDENT", 5)  # the pager says the page was lost: nothing is raised to the caller
    assert pages.lost == 1 and not gate_ok(svc) and svc.gate.page_lost_active
    with pytest.raises(EntitlementError, match="PAGE_LOST"):
        await svc.stock_quote("AAPL")
    c = httpx.AsyncClient(transport=httpx.ASGITransport(app=make_app(svc)), base_url="http://md")
    r = await c.get("/quote/AAPL")
    assert r.status_code == 503 and r.json()["error"]["codes"] == ["PAGE_LOST"]
    h = (await c.get("/health")).json()  # still up, and says why
    assert {k["name"]: k["code"] for k in h["checks"]}["entitlement"] == "PAGE_LOST"
    assert (await c.get("/entitlement")).json()["page_lost"] is True


async def test_a_page_found_lost_by_check_closes_the_gate_too(tmp_path: Path) -> None:
    inner = LosingPager()
    pages = DatedPages(inner)
    svc, _, _ = make_service(tmp_path, pages=pages)  # type: ignore[arg-type]
    pages.on_lost = svc.gate.page_lost
    await svc.gate.probe()
    inner.pending = True
    pages.check()
    assert not gate_ok(svc)
    pages.check()  # reported once


async def test_resolve_raising_is_handled_like_fire() -> None:
    inner = LosingPager()
    inner.raise_on_fire = True
    seen: list[int] = []
    pages = DatedPages(inner, on_lost=lambda: seen.append(1))
    assert pages.resolve("k", "t", "m") is None and seen == [1]


async def test_the_gate_reopens_after_the_hold_when_the_probes_answer_200_and_a_new_loss_restarts_it(
    tmp_path: Path,
) -> None:
    clock = {"now": dt.datetime(2026, 11, 30, 15, 0, tzinfo=dt.UTC)}
    svc, _, _ = make_service(tmp_path, data_handler())
    svc.gate.now = lambda: clock["now"]
    await svc.gate.probe()
    svc.gate.page_lost()
    assert not gate_ok(svc)
    clock["now"] += dt.timedelta(minutes=9)
    assert not gate_ok(svc)
    svc.gate.page_lost()  # another loss: the hold starts again
    clock["now"] += dt.timedelta(minutes=9)
    assert not gate_ok(svc)
    clock["now"] += dt.timedelta(minutes=2)
    assert gate_ok(svc)


async def test_the_pager_loop_polls_the_pager_and_survives_its_errors(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    inner = LosingPager()
    pages = DatedPages(inner)
    svc, _, _ = make_service(tmp_path, pages=pages)  # type: ignore[arg-type]
    pages.on_lost = svc.gate.page_lost
    await svc.gate.probe()
    real = asyncio.sleep

    async def quick(_s: float) -> None:
        await real(0)

    monkeypatch.setattr("quantdesk_market_data.service.asyncio.sleep", quick)
    task = asyncio.create_task(svc._pager_loop())
    inner.pending = True
    for _ in range(20):
        await real(0)
    task.cancel()
    assert svc.gate.page_lost_active


# ---- through core's real Alerts and Pager (core 0.3.0's loss rules) ----------------------------------------------

TARGET = TelegramTarget.of(SecretStr("4242:fake-token-for-tests-only_x"), "-1007")  # test values


def unreachable(_r: httpx.Request) -> httpx.Response:
    """A phone that cannot be reached (no egress yet): every send is retried, so every page is spooled."""
    raise httpx.ConnectError("unreachable")


def spooled(root: Path) -> list[Path]:
    """Every spooled page, in core 0.2.0's flat spool or 0.3.0's per-channel ones (not the 60 s markers)."""
    return [p for p in (root / "spool").glob("**/*.json") if ".p5" not in p.parts]


def until(pred: Callable[[], bool], seconds: float = 6.0) -> bool:
    """Poll `pred` in real time: the pager's watchdog and drain threads run on their own clocks."""
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if pred():
            return True
        time.sleep(0.02)
    return pred()


def closed_by_check(pages: DatedPages, svc: object) -> bool:
    pages.check()  # what the service's pager loop does every 5 s
    return not gate_ok(svc)


async def test_a_priority_5_page_that_is_only_spooled_closes_the_gate_60_s_after_it_was_raised(tmp_path: Path) -> None:
    """Core 0.3.0: a priority-5 page sent on no channel within 60 s is lost even when it is spooled (0.2.0 counted a
    spooled page as safe and kept serving). With the phone unreachable, the gate stays open for the first 60 s and
    closes, through DatedPages.on_lost, at the first pager check after them."""
    clock = {"t": 1_800_000_000.0}
    alerts = Alerts(tmp_path / "alerts", TARGET, transport=httpx.MockTransport(unreachable), clock=lambda: clock["t"])
    pager = Pager(alerts)
    pages = DatedPages(pager)
    svc, _, _ = make_service(tmp_path / "svc", pages=pages)  # type: ignore[arg-type]
    pages.on_lost = svc.gate.page_lost  # as the running service wires it
    try:
        await svc.gate.probe()
        page(pages, "md-x", "SOME_INCIDENT", 5)
        assert until(lambda: bool(spooled(tmp_path / "alerts")))  # tried, failed, spooled
        pages.check()
        assert gate_ok(svc) and pages.lost == 0  # within 60 s a spooled page is not yet a loss
        clock["t"] += 61.0
        assert until(lambda: closed_by_check(pages, svc))
        assert pages.lost == 1 and svc.gate.page_lost_active
        with pytest.raises(EntitlementError, match="PAGE_LOST"):
            await svc.stock_quote("AAPL")
    finally:
        with contextlib.suppress(Exception):
            pager.close(timeout_s=1.0)


async def test_a_legacy_flat_priority_5_spool_file_closes_the_gate_at_the_first_check_after_the_upgrade(
    tmp_path: Path,
) -> None:
    """First start on core 0.3.0: a priority-5 page that core 0.2.0 left in the flat `spool/*.json` more than 60 s
    ago was never sent, so the new pager reports it lost and the gate closes for its 10-minute hold."""
    root = tmp_path / "alerts"
    (root / "spool").mkdir(parents=True)
    raised = dt.datetime.now(dt.UTC) - dt.timedelta(minutes=5)
    old = {"key": "md-x", "id": "a" * 32, "at": raised.isoformat(), "title": "t", "message": "m", "priority": 5}
    (root / "spool" / f"{time.time_ns():020d}-{old['id']}.json").write_text(json.dumps(old), encoding="utf-8")
    pager = Pager(Alerts(root, TARGET, transport=httpx.MockTransport(unreachable)))
    pages = DatedPages(pager)
    svc, _, _ = make_service(tmp_path / "svc", pages=pages)  # type: ignore[arg-type]
    pages.on_lost = svc.gate.page_lost
    try:
        await svc.gate.probe()
        assert until(lambda: closed_by_check(pages, svc))  # no new page was fired
        assert pages.lost == 1 and svc.gate.page_lost_active
        assert svc.gate.page_hold == dt.timedelta(minutes=10)
    finally:
        with contextlib.suppress(Exception):
            pager.close(timeout_s=1.0)
