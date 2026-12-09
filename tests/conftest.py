"""Test-wide rules: no network, ever. Any socket connect or DNS lookup fails the test that tried it."""

from __future__ import annotations

import socket
from collections.abc import Iterator
from typing import Any

import pytest


class NetworkBlockedError(RuntimeError):
    pass


def _blocked(*_a: Any, **_k: Any) -> Any:
    raise NetworkBlockedError("network access is blocked in tests")


@pytest.fixture(autouse=True)
def _no_network(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    monkeypatch.setattr(socket.socket, "connect", _blocked)
    monkeypatch.setattr(socket.socket, "connect_ex", _blocked)
    monkeypatch.setattr(socket, "create_connection", _blocked)
    monkeypatch.setattr(socket, "getaddrinfo", _blocked)
    yield


@pytest.fixture(autouse=True)
def _plenty_of_disk(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """The tape's free-space guard reads the real disk unless a test passes its own `free_bytes`: on a full
    developer machine the service tests would then drop rows as `disk` and fail for a reason that is not theirs.
    The default reading reports plenty; a test of the low-disk path passes `free_bytes` and is unaffected."""
    import shutil

    real = shutil.disk_usage
    monkeypatch.setattr(shutil, "disk_usage", lambda p: real(p)._replace(free=10**13))
    yield
