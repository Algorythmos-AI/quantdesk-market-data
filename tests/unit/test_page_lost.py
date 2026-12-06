"""A lost priority-5 page (core's PageLostError) closes the gate: the service stays up and serves nothing."""

from __future__ import annotations

import asyncio
import datetime as dt
from pathlib import Path

import httpx
import pytest
from quantdesk_core.alerts import PageLostError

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
