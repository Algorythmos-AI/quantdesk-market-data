"""Test doubles. They live under tests/ only: CI proves none of this ships in the image."""

from __future__ import annotations

import datetime as dt
import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

import httpx
from pydantic import SecretStr

from quantdesk_market_data.budget import RateBudget
from quantdesk_market_data.rest import DataRest

FIXTURES = Path(__file__).parent / "fixtures"
KEY = SecretStr("test-key-id")
SECRET = SecretStr("test-secret")
T0 = dt.datetime(2026, 11, 30, 15, 0, 0, tzinfo=dt.UTC)  # a Monday, 10:00 New York


class RecordingPages:
    def __init__(self) -> None:
        self.fired: list[tuple[str, str, str, int]] = []
        self.resolved: list[tuple[str, str, str]] = []

    def fire(self, key: str, title: str, message: str, priority: int = 4) -> None:
        self.fired.append((key, title, message, priority))

    def resolve(self, key: str, title: str, message: str) -> None:
        self.resolved.append((key, title, message))

    def fired_keys(self) -> list[str]:
        return [f[0] for f in self.fired]


class Clock:
    def __init__(self, start: float = 1000.0) -> None:
        self.t = start

    def __call__(self) -> float:
        return self.t

    def advance(self, s: float) -> None:
        self.t += s


class MockData:
    """An httpx transport that records every request and answers from a function."""

    def __init__(self, handler: Callable[[httpx.Request], httpx.Response] | None = None) -> None:
        self.requests: list[httpx.Request] = []
        self._handler = handler or (lambda r: httpx.Response(200, json={}))
        self.client = httpx.AsyncClient(transport=httpx.MockTransport(self._handle))

    def _handle(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        return self._handler(request)

    def set(self, handler: Callable[[httpx.Request], httpx.Response]) -> None:
        self._handler = handler


def make_rest(
    mock: MockData,
    pages: RecordingPages | None = None,
    budget: RateBudget | None = None,
    now: dt.datetime | Callable[[], dt.datetime] = T0,
    on_forbidden: Callable[[], None] | None = None,
) -> DataRest:
    clock = now if callable(now) else (lambda: now)
    return DataRest(
        KEY,
        SECRET,
        budget or RateBudget(1000, pages=pages),
        pages=pages,
        client=mock.client,
        now=clock,
        on_forbidden=on_forbidden,
    )


def jload(name: str) -> Any:
    return json.loads((FIXTURES / name).read_text(encoding="utf-8"))


def iso(t: dt.datetime) -> str:
    return t.astimezone(dt.UTC).isoformat().replace("+00:00", "Z")


# ---- stream doubles ----
import asyncio  # noqa: E402

import msgpack  # noqa: E402
import websockets.exceptions  # noqa: E402

from quantdesk_market_data.streams import JsonCodec, MsgpackCodec  # noqa: E402


class FakeSocket:
    """A scripted websocket. `script` items: a list of documents (one frame), "close" (the server closes), or an
    Exception to raise. When the script runs out, recv blocks until the test stops the client."""

    def __init__(self, script: list[Any], codec: JsonCodec | MsgpackCodec | None = None) -> None:
        self.script = list(script)
        self.codec = codec or JsonCodec()
        self.sent: list[dict[str, Any]] = []
        self.closed = False
        self.blocked = asyncio.Event()

    async def send(self, message: str | bytes) -> None:
        if isinstance(message, bytes):
            self.sent.append(msgpack.unpackb(message, raw=False))
        else:
            self.sent.append(json.loads(message))

    async def recv(self) -> str | bytes:
        if not self.script:
            await self.blocked.wait()
            raise websockets.exceptions.ConnectionClosedOK(None, None)
        item = self.script.pop(0)
        if item == "close":
            raise websockets.exceptions.ConnectionClosedOK(None, None)
        if isinstance(item, Exception):
            raise item
        return self.codec.encode(item) if isinstance(self.codec, JsonCodec) else bytes(self.codec.encode(item))

    async def close(self) -> None:
        self.closed = True
        self.blocked.set()


class ScriptedConnect:
    """The connector double: hands out sockets in order and checks that no two are ever open at once."""

    def __init__(self, sockets: list[FakeSocket]) -> None:
        self.sockets = list(sockets)
        self.urls: list[str] = []
        self.headers: list[dict[str, str]] = []
        self.issued: list[FakeSocket] = []
        self.max_open = 0
        self.overlap = False

    async def __call__(self, url: str, headers: dict[str, str]) -> FakeSocket:
        if any(not s.closed for s in self.issued):
            self.overlap = True  # a second connection while one is still open
        self.urls.append(url)
        self.headers.append(headers)
        if not self.sockets:
            raise OSError("no more scripted sockets")
        s = self.sockets.pop(0)
        self.issued.append(s)
        self.max_open = max(self.max_open, sum(not x.closed for x in self.issued))
        return s


class Sleeps:
    """A sleep double that records the waits and yields to the loop instead of waiting."""

    def __init__(self) -> None:
        self.waits: list[float] = []

    async def __call__(self, s: float) -> None:
        self.waits.append(s)
        await asyncio.sleep(0)


class Events:
    """A stream handler double that records what it was told."""

    def __init__(self) -> None:
        self.events: list[tuple[str, list[dict[str, Any]]]] = []
        self.up: list[str] = []
        self.down: list[tuple[str, str]] = []
        self.subs: list[dict[str, Any]] = []
        self.lost: list[str] = []

    def on_events(
        self, stream: str, events: list[dict[str, Any]], recv: dt.datetime, size: int = 0, frame: Any = None
    ) -> None:
        self.events.append((stream, events))

    def on_up(self, stream: str) -> None:
        self.up.append(stream)

    def on_down(self, stream: str, reason: str) -> None:
        self.down.append((stream, reason))

    def on_subscription(self, stream: str, doc: dict[str, Any]) -> None:
        self.subs.append(doc)

    def on_entitlement_lost(self, stream: str) -> None:
        self.lost.append(stream)


async def wait_until(pred: Callable[[], bool], tries: int = 200) -> None:
    for _ in range(tries):
        if pred():
            return
        await asyncio.sleep(0)
    raise AssertionError("condition not reached")


# ---- a whole service on doubles ----
from quantdesk_core.contracts import assert_lock  # noqa: E402

from quantdesk_market_data.calendar_source import CalendarStore  # noqa: E402
from quantdesk_market_data.entitlement import EntitlementGate  # noqa: E402
from quantdesk_market_data.service import Service, vendored_contracts_dir  # noqa: E402
from quantdesk_market_data.settings import Settings  # noqa: E402
from quantdesk_market_data.state import MarketState  # noqa: E402
from quantdesk_market_data.tape import TapeRecorder  # noqa: E402


def quote_doc(bid: float = 10.0, ask: float = 10.02, t: dt.datetime = T0, **kw: Any) -> dict[str, Any]:
    return {"bp": bid, "ap": ask, "bs": 2, "as": 3, "bx": "Q", "ax": "Q", "c": ["R"], "t": iso(t), "z": "C", **kw}


def data_handler(
    sip_status: int = 200, opra_status: int = 200, stock: dict[str, Any] | None = None
) -> Callable[[httpx.Request], httpx.Response]:
    def handle(r: httpx.Request) -> httpx.Response:
        path = r.url.path
        if path == "/v2/stocks/SPY/quotes/latest":
            return httpx.Response(sip_status, json={"quote": quote_doc(), "symbol": "SPY"})
        if path == "/v1beta1/options/snapshots/SPY":
            return httpx.Response(opra_status, json={"snapshots": {}})
        if path.startswith("/v2/stocks/") and path.endswith("/quotes/latest"):
            return httpx.Response(200, json={"quote": stock or quote_doc(), "symbol": path.split("/")[3]})
        if path == "/v1beta1/options/quotes/latest":
            syms = r.url.params["symbols"].split(",")
            return httpx.Response(200, json={"quotes": {s: quote_doc(1.5, 1.6) for s in syms}})
        if path == "/v2/stocks/bars":
            return httpx.Response(200, json=jload("bars_page.json"))
        return httpx.Response(404, json={})

    return handle


def make_service(
    tmp_path: Path,
    handler: Callable[[httpx.Request], httpx.Response] | None = None,
    pages: RecordingPages | None = None,
    state_now: dt.datetime = T0,
    calendar: bool = True,
    rest_now: Callable[[], dt.datetime] | None = None,
) -> tuple[Service, MockData, RecordingPages]:
    """`calendar=False` is the degraded state (no validated calendar); the default has a real one loaded."""
    pages = pages or RecordingPages()
    mock = MockData(handler or data_handler())
    holder: dict[str, EntitlementGate] = {}
    rest = make_rest(mock, pages, now=rest_now or state_now, on_forbidden=lambda: holder["g"].lost())  # noqa: PLW0108
    gate = EntitlementGate(rest, pages, now=lambda: state_now)
    holder["g"] = gate
    state = MarketState(now=lambda: state_now, on_entitlement_lost=gate.lost)
    cal_mock = MockData(lambda r: httpx.Response(404))
    cal = CalendarStore(tmp_path / "calendar.json", None, client=cal_mock.client, now=lambda: state_now)
    if calendar:
        from tests.unit.test_calendar import rows

        today = state_now.date()
        start, end = today - dt.timedelta(days=10), today + dt.timedelta(days=400)
        cal.calendar = cal._build(rows(start, end), start, end, today)
        cal.fetched_at = state_now
    svc = Service(
        settings=Settings(data_dir=tmp_path),
        rest=rest,
        budget=rest.budget,
        gate=gate,
        calendar=cal,
        state=state,
        recorder=TapeRecorder(tmp_path / "tape", pages=pages, calendar_degraded=lambda: cal.calendar is None),
        sip=None,
        opra=None,
        contracts_sha256=assert_lock(vendored_contracts_dir()),
        pages=pages,
        now=lambda: state_now,
    )
    return svc, mock, pages
