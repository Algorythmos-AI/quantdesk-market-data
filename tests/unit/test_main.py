"""The job entry points: archive (17:00) and the container healthcheck. The probe job's logic is the gate's (test_entitlement)."""

from __future__ import annotations

import datetime as dt
import time
from email.message import Message
from pathlib import Path
from typing import Any

import pytest

from quantdesk_market_data.__main__ import _archive, _healthcheck, main
from quantdesk_market_data.settings import Settings
from quantdesk_market_data.tape import TapeRecorder
from tests.unit.test_tape import MemoryStore, rec

OLD = dt.datetime(2026, 11, 20, 15, 0, tzinfo=dt.UTC)


@pytest.fixture(autouse=True)
def _no_sleep(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(time, "sleep", lambda s: None)


def settings(tmp_path: Path, bucket: str | None = "qd-md-tape") -> Settings:
    return Settings(data_dir=tmp_path, tape_bucket=bucket)


def test_the_archive_job_seals_closed_sessions_uploads_and_exits_0(tmp_path: Path) -> None:
    r = rec(tmp_path / "tape")
    r.record("sip", [{"T": "q", "S": "A"}], OLD)
    r.flush()
    store = MemoryStore()
    assert _archive(settings(tmp_path), tmp_path / "no-secrets", store) == 0
    assert (tmp_path / "tape" / "2026-11-20" / "manifest.json").exists()  # sealed by the job (the service was down)
    assert any(k[1].endswith("manifest.json") for k in store.objects)
    assert _archive(settings(tmp_path), tmp_path / "no-secrets", store) == 0  # a second run uploads nothing new


def test_the_archive_job_exits_1_when_an_upload_fails_and_2_when_not_configured(tmp_path: Path) -> None:
    r = rec(tmp_path / "tape")
    r.record("sip", [{"T": "q"}], OLD)
    r.flush()

    class Broken(MemoryStore):
        def put(self, *a: object, **k: object):  # type: ignore[no-untyped-def]
            from tests.unit.test_tape import Reply

            return Reply(500)

    assert _archive(settings(tmp_path), tmp_path / "x", Broken()) == 1
    assert _archive(settings(tmp_path, bucket=None), tmp_path / "x", MemoryStore()) == 2
    assert _archive(settings(tmp_path, bucket="trading-backups"), tmp_path / "x", MemoryStore()) == 2
    assert _archive(settings(tmp_path), tmp_path / "no-secrets") == 2  # no R2 secret files: nothing is sent


def test_the_archive_job_never_seals_an_open_session(tmp_path: Path) -> None:
    now = dt.datetime.now(dt.UTC)
    r = TapeRecorder(tmp_path / "tape", free_bytes=lambda p: 10**12)
    r.record("sip", [{"T": "q"}], now)
    r.flush()
    _archive(settings(tmp_path), tmp_path / "x", MemoryStore())
    assert not list((tmp_path / "tape").glob("*/manifest.json"))


def test_the_healthcheck_is_liveness_only_a_503_health_is_still_alive(monkeypatch: pytest.MonkeyPatch) -> None:
    import io
    import urllib.error
    import urllib.request

    def answer(code: int) -> Any:
        def f(url: str, timeout: float = 0) -> Any:
            raise urllib.error.HTTPError(url, code, "x", Message(), io.BytesIO(b"{}"))

        return f

    monkeypatch.setattr(urllib.request, "urlopen", answer(503))
    assert _healthcheck(Settings()) == 0
    monkeypatch.setattr(urllib.request, "urlopen", answer(500))
    assert _healthcheck(Settings()) == 1


def test_the_healthcheck_fails_when_nothing_answers() -> None:
    assert _healthcheck(Settings()) == 1
    assert main(["healthcheck"]) == 1


def test_the_pager_gets_the_explicit_proxy_from_settings(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Core's alert client ignores HTTPS_PROXY (trust_env is off): the proxy is passed explicitly."""
    from quantdesk_core import alerts as core_alerts

    from quantdesk_market_data.__main__ import _pager

    seen: dict[str, Any] = {}

    def fake(
        root: Path, secrets_dir: Path = Path("/x"), base: str = "", proxy: str | None = None, owner: str | None = None
    ) -> object:
        seen["proxy"] = proxy
        raise FileNotFoundError

    monkeypatch.setattr(core_alerts.Alerts, "from_secrets", staticmethod(fake))
    assert Settings.from_env({"QD_PROXY_URL": "http://egress-proxy:3128"}).proxy_url == "http://egress-proxy:3128"
    with pytest.raises(FileNotFoundError):
        _pager(Settings(proxy_url="http://egress-proxy:3128"), tmp_path, "md-jobs")
    assert seen["proxy"] == "http://egress-proxy:3128"
