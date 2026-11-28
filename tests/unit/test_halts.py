"""Halt and LULD state (H6): three values, never "not halted" from silence."""

from __future__ import annotations

import datetime as dt
from typing import Any

from quantdesk_market_data.halts import HaltBook
from tests.helpers import T0

MORNING = dt.datetime(2026, 11, 30, 8, 30, tzinfo=dt.UTC)  # 03:30 New York, before the 04:00 baseline


def book(at: dt.datetime = MORNING) -> HaltBook:
    b = HaltBook()
    b.on_subscription(True, True, at)
    return b


def status(sym: str, sc: str, rc: str = "", z: str = "C", t: str = "2026-11-30T15:00:01Z") -> dict[str, Any]:
    return {"T": "s", "S": sym, "sc": sc, "rc": rc, "z": z, "t": t}


def test_h6_no_answer_before_the_subscription_is_acknowledged() -> None:
    v = HaltBook().view("XYZ", T0)
    assert v.state == "unknown" and v.why_unknown == "HALT_FEED_NOT_COVERED"


def test_h6_both_channels_must_be_acknowledged_for_coverage() -> None:
    b = HaltBook()
    b.on_subscription(True, False, MORNING)
    assert b.view("XYZ", T0).state == "unknown"
    b.on_subscription(True, True, MORNING)
    assert b.view("XYZ", T0).state == "trading"


def test_h6_silence_is_trading_only_with_coverage_since_the_premarket_baseline() -> None:
    assert book(MORNING).view("XYZ", T0).state == "trading"
    late = book(T0 - dt.timedelta(minutes=10))  # connected mid-session: a halt before that is invisible
    v = late.view("XYZ", T0)
    assert v.state == "unknown" and v.why_unknown == "HALT_NO_EVIDENCE"


def test_h6_a_regular_print_after_coverage_began_is_evidence_of_trading() -> None:
    late = book(T0 - dt.timedelta(minutes=10))
    late.on_print("XYZ", T0)
    assert late.view("XYZ", T0).state == "trading"
    assert late.view("OTHER", T0).state == "unknown"


def test_h6_utp_halt_then_quote_resume_is_still_halted_and_only_trading_resume_ends_it() -> None:
    b = book()
    b.on_status(status("XYZ", "H", "T12"), T0)
    assert b.view("XYZ", T0).state == "halted"
    b.on_status(status("XYZ", "Q", "R"), T0)
    v = b.view("XYZ", T0)
    assert v.state == "halted" and v.quote_only  # Q is not a trading resume
    b.on_status(status("XYZ", "T", "R"), T0)
    assert b.view("XYZ", T0).state == "trading"


def test_h6_cta_codes_2_and_3_and_the_volatility_pause() -> None:
    b = book()
    b.on_status(status("AAA", "2", "M", z="A"), T0)
    assert b.view("AAA", T0).state == "halted"
    b.on_status(status("AAA", "3", z="A"), T0)
    assert b.view("AAA", T0).state == "trading"
    b.on_status(status("BBB", "P", "LUDP"), T0)
    assert b.view("BBB", T0).state == "halted"


def test_h6_informational_codes_change_nothing() -> None:
    b = book()
    for code in ("5", "6", "7", "8", "9", "A", "C", "D", "E", "F"):
        b.on_status(status("XYZ", code, z="A"), T0)
    assert b.view("XYZ", T0).state == "trading"
    b.on_status(status("XYZ", "H"), T0)
    b.on_status(status("XYZ", "E", z="A"), T0)  # a short-sale restriction message does not clear a halt
    assert b.view("XYZ", T0).state == "halted"


def test_h6_an_unknown_status_code_fails_closed_for_that_symbol() -> None:
    b = book()
    b.on_status(status("XYZ", "?"), T0)
    v = b.view("XYZ", T0)
    assert v.state == "unknown" and v.why_unknown == "HALT_CODE_UNKNOWN" and b.bad_codes == 1


def test_h6_a_disconnect_makes_everything_unknown_until_new_evidence() -> None:
    b = book()
    b.on_status(status("XYZ", "H"), T0)
    b.on_status(status("ABC", "T"), T0)
    b.on_disconnect()
    assert b.view("XYZ", T0).state == "unknown" and b.view("ABC", T0).state == "unknown"
    b.on_subscription(True, True, T0)  # reconnected mid-session
    assert b.view("XYZ", T0).state == "unknown"  # a halt may have ended unseen, or not
    assert b.view("ABC", T0).state == "unknown"
    b.on_status(status("XYZ", "T"), T0)
    assert b.view("XYZ", T0).state == "trading"


def test_h6_market_wide_circuit_breaker_sets_the_flag_and_mwcq_clears_it() -> None:
    b = book()
    b.on_status(status("SPY", "2", "1", z="B"), T0)
    assert b.market_wide()["halted"] and b.market_wide()["level"] == "1"
    b.on_status(status("SPY", "H", "MWC2"), T0)
    assert b.market_wide()["level"] == "MWC2"
    b.on_status(status("SPY", "T", "MWCQ"), T0)
    assert not b.market_wide()["halted"]


def test_h6_luld_bands_are_kept_and_do_not_change_halt_state() -> None:
    b = book()
    b.on_luld({"T": "l", "S": "XYZ", "u": 3.24, "d": 2.65, "i": "B", "t": "2026-11-30T15:00:00Z", "z": "C"}, T0)
    v = b.view("XYZ", T0)
    assert v.state == "trading" and v.luld is not None and v.luld["up"] == 3.24 and v.luld["down"] == 2.65
