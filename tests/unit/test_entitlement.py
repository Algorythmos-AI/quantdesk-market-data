"""The entitlement probe: SIP and OPRA must each answer 200, else page and refuse to serve."""

from __future__ import annotations

from pathlib import Path

import httpx
import pytest

from quantdesk_market_data.errors import EntitlementError
from tests.helpers import data_handler, make_service


async def test_both_feeds_answering_200_opens_the_gate() -> None:
    from quantdesk_market_data.entitlement import EntitlementGate
    from tests.helpers import MockData, RecordingPages, make_rest

    mock = MockData(data_handler())
    gate = EntitlementGate(make_rest(mock), RecordingPages())
    assert await gate.probe()
    assert gate.ok and gate.as_json()["sip"]["status"] == 200 and gate.as_json()["opra"]["status"] == 200


async def test_the_probe_is_rest_only_and_names_both_feeds() -> None:
    from quantdesk_market_data.entitlement import EntitlementGate
    from tests.helpers import MockData, make_rest

    mock = MockData(data_handler())
    await EntitlementGate(make_rest(mock)).probe()
    assert [r.url.host for r in mock.requests] == ["data.alpaca.markets"] * 2  # no stream host: no 406 for the service
    assert sorted(r.url.params["feed"] for r in mock.requests) == ["opra", "sip"]


async def test_entitlement_refusal_when_sip_does_not_answer_200(tmp_path: Path) -> None:
    svc, _, pages = make_service(tmp_path, data_handler(sip_status=403))
    assert not await svc.gate.probe()
    assert svc.gate.sip is not None and svc.gate.sip.status == 403
    assert "md-entitlement" in pages.fired_keys() and pages.fired[-1][3] == 5
    with pytest.raises(EntitlementError):
        await svc.stock_quote("AAPL")
    with pytest.raises(EntitlementError):
        svc.halt("AAPL")


async def test_entitlement_refusal_when_opra_does_not_answer_200(tmp_path: Path) -> None:
    svc, _, pages = make_service(tmp_path, data_handler(opra_status=403))
    assert not await svc.gate.probe()
    assert svc.gate.opra is not None and svc.gate.opra.status == 403 and "md-entitlement" in pages.fired_keys()
    with pytest.raises(EntitlementError):
        await svc.option_quote("AAPL261218C00200000")


async def test_entitlement_refusal_on_a_401_a_429_and_a_server_error(tmp_path: Path) -> None:
    for status in (401, 429, 500):
        svc, _, _ = make_service(tmp_path, data_handler(sip_status=status))
        assert not await svc.gate.probe()
        assert svc.gate.sip is not None and svc.gate.sip.status != 200
        with pytest.raises(EntitlementError):
            svc.require_serving()


async def test_a_429_with_a_long_retry_after_on_the_first_probe_is_a_result_not_a_crash(tmp_path: Path) -> None:
    def handler(r: httpx.Request) -> httpx.Response:
        return httpx.Response(429, headers={"retry-after": "30"})

    svc, mock, pages = make_service(tmp_path, handler)
    assert not await svc.gate.probe()  # the OPRA probe is held back by the cooldown: BudgetExhausted, handled
    assert svc.gate.sip is not None and svc.gate.sip.status == 429
    assert svc.gate.opra is not None and svc.gate.opra.status is None and svc.gate.opra.code == "BUDGET_EXHAUSTED"
    assert len(mock.requests) == 1 and "md-entitlement" in pages.fired_keys()
    with pytest.raises(EntitlementError):
        svc.require_serving()


async def test_a_background_loop_survives_a_failed_iteration(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import asyncio

    svc, _, _ = make_service(tmp_path)
    calls = {"n": 0}

    async def flaky() -> bool:
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("bug")
        return True

    svc.gate.probe = flaky  # type: ignore[method-assign]
    real_sleep = asyncio.sleep

    async def quick(_s: float) -> None:
        await real_sleep(0)

    monkeypatch.setattr("quantdesk_market_data.service.asyncio.sleep", quick)
    task = asyncio.create_task(svc._entitlement_loop())
    for _ in range(50):
        await real_sleep(0)
        if calls["n"] >= 3:
            break
    task.cancel()
    assert calls["n"] >= 3  # the loop went on after the first iteration raised


async def test_nothing_is_served_before_the_first_probe(tmp_path: Path) -> None:
    svc, mock, _ = make_service(tmp_path)
    with pytest.raises(EntitlementError):
        await svc.stock_quote("AAPL")
    assert mock.requests == []  # a refused request reaches nobody


async def test_a_403_on_any_data_request_closes_the_gate_at_once(tmp_path: Path) -> None:
    def handler(r: httpx.Request) -> httpx.Response:
        return data_handler()(r) if "SPY" in r.url.path else httpx.Response(403)

    svc, _, pages = make_service(tmp_path, handler)
    assert await svc.gate.probe()
    from quantdesk_market_data.errors import DataAuthError

    with pytest.raises(DataAuthError):
        await svc.stock_quote("AAPL")
    assert not svc.gate.ok and "md-data-403" in pages.fired_keys()


async def test_the_gate_reopens_when_a_later_probe_answers_200_and_resolves_the_page(tmp_path: Path) -> None:
    status = {"sip": 403}
    svc, _, pages = make_service(tmp_path, lambda r: data_handler(sip_status=status["sip"])(r))  # noqa: PLW0108
    assert not await svc.gate.probe()
    status["sip"] = 200
    assert await svc.gate.probe()
    assert pages.resolved and pages.resolved[-1][0] == "md-entitlement"


async def test_streams_are_not_started_while_the_entitlement_is_unproven(tmp_path: Path) -> None:
    svc, _, _ = make_service(tmp_path, data_handler(sip_status=403))
    await svc.gate.probe()
    svc._ensure_streams()
    assert svc._streams_started is False
