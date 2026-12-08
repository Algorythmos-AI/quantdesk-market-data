"""The 60-second health heartbeat to quantdesk-api: signed with core's scheme, never blocking the data path."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

import httpx
import pytest
from pydantic import SecretStr
from quantdesk_core.publish import verify

from quantdesk_market_data import API_KEY_ID, SERVICE_NAME
from quantdesk_market_data.heartbeat import HealthPublisher, check_api_url
from tests.helpers import make_service

KEY = SecretStr("publish-secret")


def publisher(
    handler: Callable[[httpx.Request], httpx.Response], now: float = 1_800_000_000.0
) -> tuple[HealthPublisher, list[httpx.Request]]:
    seen: list[httpx.Request] = []

    def h(r: httpx.Request) -> httpx.Response:
        seen.append(r)
        return handler(r)

    c = httpx.AsyncClient(transport=httpx.MockTransport(h))
    return HealthPublisher("http://api:8000", API_KEY_ID, KEY, client=c, clock=lambda: now), seen


async def test_the_health_document_is_posted_signed_to_ingest_health(tmp_path: Path) -> None:
    svc, _, _ = make_service(tmp_path)
    pub, seen = publisher(lambda r: httpx.Response(200))
    assert await pub.send(svc.health())
    r = seen[0]
    assert str(r.url) == "http://api:8000/ingest/health"
    assert verify(r.content, dict(r.headers), {API_KEY_ID: KEY}, now=1_800_000_000.0) == API_KEY_ID
    assert json.loads(r.content)["schema"] == "quantdesk/health@1" and json.loads(r.content)["service"] == SERVICE_NAME


async def test_each_send_has_its_own_second_so_the_api_never_sees_a_replay(tmp_path: Path) -> None:
    pub, seen = publisher(lambda r: httpx.Response(200))
    for _ in range(3):
        await pub.send({"a": 1})
    assert [r.headers["x-qd-timestamp"] for r in seen] == ["1800000000", "1800000001", "1800000002"]


async def test_a_409_counts_as_delivered_and_any_failure_is_a_code_never_a_raise() -> None:
    ok, _ = publisher(lambda r: httpx.Response(409))
    assert await ok.send({"a": 1})
    for handler, code in ((lambda r: httpx.Response(503), "http_503"), (lambda r: httpx.Response(401), "http_401")):
        pub, _ = publisher(handler)
        assert not await pub.send({"a": 1}) and pub.last_code == code

    def boom(r: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("api down")

    pub, _ = publisher(boom)
    assert not await pub.send({"a": 1}) and pub.last_code == "network_ConnectError"
    assert not await pub.send({"bad": object()}) and pub.last_code.startswith("error_")


class FakeTime:
    """A monotonic clock and a sleep that advances it: the heartbeat's schedule runs without waiting."""

    def __init__(self) -> None:
        self.t = 0.0
        self.slept: list[float] = []
        self.stall_once = 0.0  # extra seconds the next sleep takes (the loop was blocked)

    def monotonic(self) -> float:
        return self.t

    async def sleep(self, s: float) -> None:
        self.slept.append(s)
        wake = self.t + s + self.stall_once  # an absolute wake time, as asyncio.sleep's is
        self.stall_once = 0.0
        for _ in range(3):  # the send task of this tick starts now, at the boundary; then the time passes
            await asyncio.sleep(0)
        self.t = max(self.t, wake)
        await asyncio.sleep(0)


def scheduled(
    handler: Callable[[httpx.Request], Any], ft: FakeTime, **kw: Any
) -> tuple[HealthPublisher, list[float], list[tuple[bool, str]]]:
    at: list[float] = []
    results: list[tuple[bool, str]] = []

    def h(r: httpx.Request) -> Any:
        at.append(ft.t)
        return handler(r)

    c = httpx.AsyncClient(transport=httpx.MockTransport(h))
    pub = HealthPublisher(
        "http://api:8000",
        API_KEY_ID,
        KEY,
        client=c,
        clock=lambda: 1_800_000_000.0 + ft.t,
        monotonic=ft.monotonic,
        sleep=ft.sleep,
        on_result=lambda ok, code: results.append((ok, code)),
        **kw,
    )
    return pub, at, results


async def run_ticks(pub: HealthPublisher, doc: Callable[[], dict[str, Any]], ft: FakeTime, ticks: int) -> None:
    task = asyncio.create_task(pub.run(doc))
    for _ in range(200):
        await asyncio.sleep(0)
        if pub.ticks >= ticks:
            break
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


async def test_the_loop_survives_a_dead_api_and_a_failing_document(tmp_path: Path) -> None:
    ft = FakeTime()
    pub, at, results = scheduled(lambda r: httpx.Response(503), ft)
    calls = {"n": 0}

    def doc() -> dict[str, Any]:
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("bug")
        return {"a": calls["n"]}

    await run_ticks(pub, doc, ft, 4)
    assert calls["n"] >= 3 and len(at) >= 2  # it went on after the bug and after the 503s
    assert all(not ok and code == "http_503" for ok, code in results)


async def test_ticks_stay_on_the_minute_boundary_when_sends_are_slow_or_fail() -> None:
    ft = FakeTime()
    n = {"i": 0}

    async def slow(r: httpx.Request) -> httpx.Response:
        n["i"] += 1
        ft.t += 2.5  # the send takes 2.5 s (today that stretched every later minute by 2.5 s)
        return httpx.Response(200 if n["i"] % 2 else 503)

    pub, at, results = scheduled(slow, ft)
    await run_ticks(pub, lambda: {"a": 1}, ft, 5)
    assert at == [0.0, 60.0, 120.0, 180.0, 240.0]  # every tick starts on its boundary
    assert len(results) == 5 and [ok for ok, _ in results] == [True, False, True, False, True]
    assert pub.missed == 0 and pub.sent == 3


async def test_a_send_cut_off_by_the_deadline_is_reported_once_and_the_next_tick_is_still_on_time() -> None:
    ft = FakeTime()
    gate = asyncio.Event()

    async def hang(r: httpx.Request) -> httpx.Response:
        await gate.wait()  # never set: the api accepts the connection and says nothing
        return httpx.Response(200)

    pub, at, results = scheduled(hang, ft, send_deadline_s=0.01)
    task = asyncio.create_task(pub.run(lambda: {"a": 1}))
    await asyncio.sleep(0.2)  # real time: a few deadlines pass while the fake clock runs the schedule
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert results and all(r == (False, "timeout_SendDeadline") for r in results)
    assert len(results) <= pub.ticks  # exactly one result per completed tick, none for a tick cut by the stop
    assert at[:3] == [0.0, 60.0, 120.0] and pub.last_code == "timeout_SendDeadline"


async def test_boundaries_that_passed_during_a_stall_are_counted_and_skipped_never_sent_in_a_burst() -> None:
    ft = FakeTime()
    pub, at, results = scheduled(lambda r: httpx.Response(200), ft)
    ft.stall_once = 130.0  # the first sleep(60) wakes at 190: the 60 and 120 boundaries are gone
    await run_ticks(pub, lambda: {"a": 1}, ft, 3)
    assert at == [0.0, 190.0, 240.0]  # the 180 tick runs as soon as the loop is back; 240 is on time again
    assert pub.missed == 2 and pub.ticks == 3 and len(results) == 3


async def test_a_hung_api_is_cut_off_and_the_service_start_does_not_wait_for_it(tmp_path: Path) -> None:
    svc, _, _ = make_service(tmp_path)
    started = asyncio.Event()

    async def hang(r: httpx.Request) -> httpx.Response:
        started.set()
        await asyncio.sleep(3600)
        return httpx.Response(200)

    c = httpx.AsyncClient(transport=httpx.MockTransport(hang))
    svc.heartbeat = HealthPublisher("http://api:8000", API_KEY_ID, KEY, client=c)
    await asyncio.wait_for(svc.start(), 5)  # start returns while the heartbeat hangs in its own task
    await asyncio.wait_for(started.wait(), 5)
    assert await svc.stock_quote("AAPL")  # the data path answers meanwhile
    await asyncio.wait_for(svc.stop(), 5)


def test_the_api_url_rule() -> None:
    assert check_api_url("http://api:8000/") == "http://api:8000"
    assert check_api_url("https://api.example.com") == "https://api.example.com"
    for bad in (
        "http://example.com:8000",
        "http://10.0.0.5:8000",
        "http://localhost:8000",
        "ftp://api",
        "http://u:p@api",
        "http://api?x=1",
    ):
        with pytest.raises(ValueError):
            check_api_url(bad)
    with pytest.raises(ValueError, match="key id"):
        HealthPublisher("http://api:8000", "Bad Key", KEY)
