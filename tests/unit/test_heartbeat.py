"""The 60-second health heartbeat to quantdesk-api: signed with core's scheme, never blocking the data path."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Callable
from pathlib import Path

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


async def test_the_loop_survives_a_dead_api_and_a_failing_document(tmp_path: Path) -> None:
    pub, seen = publisher(lambda r: httpx.Response(503))
    calls = {"n": 0}

    def doc() -> dict[str, object]:
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("bug")
        return {"a": calls["n"]}

    task = asyncio.create_task(pub.run(doc, interval_s=0.0))
    for _ in range(100):
        await asyncio.sleep(0)
        if len(seen) >= 2:
            break
    task.cancel()
    assert calls["n"] >= 3 and len(seen) >= 2  # it went on after the bug and after the 503s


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
