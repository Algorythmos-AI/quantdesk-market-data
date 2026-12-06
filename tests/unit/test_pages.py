"""Pages through core's real Alerts: a second incident must page again (core's fire() is once per key)."""

from __future__ import annotations

import asyncio
import datetime as dt
import json
import re
from pathlib import Path
from typing import Any

import httpx
from pydantic import SecretStr
from quantdesk_core.alerts import Alerts
from quantdesk_core.telegram import TelegramTarget

from quantdesk_market_data.budget import RateBudget
from quantdesk_market_data.pages import DatedPages, page, recovered
from quantdesk_market_data.streams import Backoff, sip_client
from tests.helpers import (
    KEY,
    SECRET,
    Clock,
    Events,
    FakeSocket,
    MockData,
    RecordingPages,
    ScriptedConnect,
    Sleeps,
    make_rest,
    wait_until,
)

CONNECTED = [{"T": "success", "msg": "connected"}]
AUTHED = [{"T": "success", "msg": "authenticated"}]
E406 = [{"T": "error", "code": 406, "msg": "connection limit exceeded"}]


TARGET = TelegramTarget.of(SecretStr("4242:fake-token-for-tests-only_x"), "-1007")  # test values


class Phone:
    """The Telegram Bot API as a transport double: the text of every delivered page, without core's
    `QuantDesk <PRIORITY>: ` prefix (what this service wrote)."""

    def __init__(self, tmp_path: Path, day: dt.date = dt.date(2026, 11, 30)) -> None:
        self.bodies: list[str] = []
        self.day = day

        def handle(r: httpx.Request) -> httpx.Response:
            text = json.loads(r.content)["text"]
            self.bodies.append(re.sub(r"^QuantDesk [A-Z]+(: )?", "", text))
            return httpx.Response(200, json={"ok": True})

        self.alerts = Alerts(tmp_path / "alerts", TARGET, transport=httpx.MockTransport(handle))
        self.pages = DatedPages(self.alerts, today=lambda: self.day)


def test_without_a_resolve_core_sends_a_key_only_once() -> None:
    """The failure this design avoids: documents core's behaviour, so a change in it is noticed."""
    import tempfile

    with tempfile.TemporaryDirectory() as d:
        n = Phone(Path(d))
        page(n.pages, "md-x", "SOME_INCIDENT")
        page(n.pages, "md-x", "SOME_INCIDENT")
        assert len(n.bodies) == 1


def test_every_429_pages_because_each_halving_has_its_own_key(tmp_path: Path) -> None:
    n = Phone(tmp_path)
    b = RateBudget(1000, monotonic=Clock(), pages=n.pages)
    b.on_429()
    b.on_429()
    b.on_429()
    assert [x for x in n.bodies if "rest_429_budget_halved" in x] and len(n.bodies) == 3


def test_a_new_day_pages_again_for_the_same_incident(tmp_path: Path) -> None:
    n = Phone(tmp_path)
    page(n.pages, "md-entitlement", "ENTITLEMENT_LOST", 5)
    page(n.pages, "md-entitlement", "ENTITLEMENT_LOST", 5)
    assert len(n.bodies) == 1
    n.day = dt.date(2026, 12, 1)
    page(n.pages, "md-entitlement", "ENTITLEMENT_LOST", 5)
    assert len(n.bodies) == 2


def test_a_resolved_incident_pages_again_the_same_day(tmp_path: Path) -> None:
    n = Phone(tmp_path)
    page(n.pages, "md-entitlement-job", "ENTITLEMENT_PROBE_FAILED", 5)
    recovered(n.pages, "md-entitlement-job", "ENTITLEMENT_PROBE_FAILED")
    page(n.pages, "md-entitlement-job", "ENTITLEMENT_PROBE_FAILED", 5)
    assert len(n.bodies) == 3 and "recovered" in n.bodies[1]


async def test_a_second_406_pages_after_the_stream_came_back_in_between(tmp_path: Path) -> None:
    n = Phone(tmp_path)
    socks = [
        FakeSocket([CONNECTED, AUTHED, E406]),
        FakeSocket([CONNECTED, AUTHED, [], "close"]),  # live for a moment, then closed
        FakeSocket([CONNECTED, AUTHED, E406]),
        FakeSocket([CONNECTED, AUTHED, []]),
    ]
    conn, sleeps, ev = ScriptedConnect(socks), Sleeps(), Events()
    c = sip_client(KEY, SECRET, ev, n.pages, connect=conn, sleep=sleeps, backoff=Backoff(rng=lambda: 1.0))
    task = asyncio.create_task(c.run())
    await wait_until(lambda: len(conn.issued) >= 4 and len(ev.up) >= 2)
    await c.stop()
    await asyncio.wait_for(task, 5)
    assert sum("stream_406_connection_limit" in b for b in n.bodies) == 2  # both incidents paged
    assert not conn.overlap


async def test_a_401_page_is_resolved_by_the_next_good_answer() -> None:
    state = {"n": 0}

    def handler(r: httpx.Request) -> httpx.Response:
        state["n"] += 1
        return (
            httpx.Response(401)
            if state["n"] == 1
            else httpx.Response(200, json={"quote": {"t": "2026-11-30T15:00:00Z"}})
        )

    pages = RecordingPages()
    rest = make_rest(MockData(handler), pages)
    import pytest

    from quantdesk_market_data.errors import DataAuthError

    with pytest.raises(DataAuthError):
        await rest.stock_latest_quote("AAPL")
    await rest.stock_latest_quote("AAPL")
    assert pages.fired_keys() == ["md-data-401"] and [r[0] for r in pages.resolved] == ["md-data-401"]


def test_no_page_text_is_ever_anything_but_a_code(tmp_path: Path) -> None:
    n = Phone(tmp_path)
    for k, c in (("a", "REST_429_BUDGET_HALVED"), ("b", "STREAM_406_CONNECTION_LIMIT"), ("c", "TAPE_DISK_LOW")):
        page(n.pages, k, c)
    assert all(b == b.lower() and "$" not in b for b in n.bodies)


async def _noop(*_a: Any) -> None:
    return None
