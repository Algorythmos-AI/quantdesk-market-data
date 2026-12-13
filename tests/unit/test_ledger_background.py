"""The P2 ledger is written on the asyncio loop at every heartbeat and every 429, to the volume the tape writer fsyncs.
In the service it writes on its own thread: a slow disk delays the record, never the loop that serves quotes."""

from __future__ import annotations

import datetime as dt
import threading
import time
from pathlib import Path

import pytest

from quantdesk_market_data import ledger as ledger_mod
from quantdesk_market_data.ledger import Ledger, read

T0 = dt.datetime(2026, 12, 9, 15, 0, tzinfo=dt.UTC)


def test_a_slow_disk_never_holds_the_caller_and_the_rows_land_in_order(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    gate = threading.Event()
    real = ledger_mod.Ledger._write

    def slow(self: Ledger, day: dt.date, line: str) -> None:
        gate.wait(5)  # an fsync stuck behind the tape's
        real(self, day, line)

    monkeypatch.setattr(ledger_mod.Ledger, "_write", slow)
    led = Ledger(tmp_path / "p2", now=lambda: T0, background=True)
    t = time.monotonic()
    for i in range(3):
        led.add("hb", n=i)
    assert time.monotonic() - t < 0.5  # returned at once, while the disk is held
    gate.set()
    led.close()
    assert [r["n"] for r in read(tmp_path / "p2", T0.date())] == [0, 1, 2]


def test_a_full_queue_drops_the_row_and_never_blocks(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    gate = threading.Event()
    monkeypatch.setattr(ledger_mod.Ledger, "_write", lambda self, day, line: gate.wait(5))
    led = Ledger(tmp_path / "p2", now=lambda: T0, background=True, max_queue=2)
    t = time.monotonic()
    for i in range(10):
        led.add("hb", n=i)
    assert time.monotonic() - t < 0.5 and led.dropped >= 1
    gate.set()
    led.close()


def test_close_keeps_to_one_deadline_however_the_disk_is_held(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    # the queue is full and the writer is stuck: close may not spend more than what is left of the stop budget
    gate = threading.Event()
    monkeypatch.setattr(ledger_mod.Ledger, "_write", lambda self, day, line: gate.wait(10))
    led = Ledger(tmp_path / "p2", now=lambda: T0, background=True, max_queue=1)
    for i in range(3):
        led.add("hb", n=i)
    t = time.monotonic()
    led.close(deadline=t + 0.3)
    assert time.monotonic() - t < 0.8
    gate.set()


def test_close_with_the_deadline_already_passed_returns_at_once(tmp_path: Path) -> None:
    led = Ledger(tmp_path / "p2", now=lambda: T0, background=True)
    t = time.monotonic()
    led.close(deadline=t - 1)
    assert time.monotonic() - t < 0.2


def test_drops_are_counted_by_the_new_york_day_of_the_row(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    gate = threading.Event()
    monkeypatch.setattr(ledger_mod.Ledger, "_write", lambda self, day, line: gate.wait(5))
    clock = [dt.datetime(2026, 12, 9, 4, 50, tzinfo=dt.UTC)]  # 23:50 New York, 8 Dec
    led = Ledger(tmp_path / "p2", now=lambda: clock[0], background=True, max_queue=1)
    for _ in range(4):
        led.add("429")
    clock[0] = dt.datetime(2026, 12, 9, 5, 10, tzinfo=dt.UTC)  # 00:10 New York, 9 Dec
    for _ in range(2):
        led.add("429")
    gate.set()
    led.close()
    assert led.dropped_on(dt.date(2026, 12, 9)) == 2 and led.dropped_on(dt.date(2026, 12, 8)) >= 2
