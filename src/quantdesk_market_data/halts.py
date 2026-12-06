"""Halt and LULD state from the SIP `statuses` and `lulds` channels (H6).

The answer for a symbol has three values, never two: `halted`, `trading`, `unknown`. Silence is not "trading": a
halt that began before this process connected sends no message until it ends. So a symbol with no status message is
`trading` only on evidence that it traded after coverage began:

  * an explicit resume message (CTA `3`, UTP `T`) after the last halt; or
  * a regular trade print received while coverage was continuous and no later halt message; or
  * continuous coverage since the pre-market baseline (04:00 ET) of the current day with no halt message.

Anything else, and everything after a disconnect or before the first subscription acknowledgement, is `unknown`.
Engines and execution treat `unknown` like `halted`: no new entry and no exit into it.

Status codes (Alpaca's docs, docs/alpaca-facts.md): tapes A and B (CTA): `2` halt, `3` resume. Tape C and O (UTP): `H` halt,
`P` volatility pause (a halt), `T` trading resumption, and `Q` quotation resumption, which is NOT a trading resume
(the symbol stays halted, `quote_only` is set). The other codes are informational (price indications, imbalances,
short-sale restriction, the LULD indicator `F`) and change no halt state. A code that is none of these is
`unknown` for that symbol (fail closed). Market-wide circuit breaker reason codes (`1`, `2`, `3`, `MWC0..3`) set the
market-wide flag; `MWCQ` clears it.
"""

from __future__ import annotations

import datetime as dt
from dataclasses import dataclass, field
from typing import Any, Final, Literal

from quantdesk_core.clock import ET, et, require_aware

State = Literal["halted", "trading", "unknown"]

CTA_HALT: Final = frozenset({"2"})
CTA_RESUME: Final = frozenset({"3"})
UTP_HALT: Final = frozenset({"H", "P"})
UTP_RESUME: Final = frozenset({"T"})
UTP_QUOTE_RESUME: Final = frozenset({"Q"})
INFORMATIONAL: Final = frozenset({"5", "6", "7", "8", "9", "A", "C", "D", "E", "F"})
MARKET_WIDE_REASONS: Final = frozenset({"1", "2", "3", "MWC0", "MWC1", "MWC2", "MWC3"})
MARKET_WIDE_CLEAR: Final = frozenset({"MWCQ"})
CTA_TAPES: Final = frozenset({"A", "B"})
UTP_TAPES: Final = frozenset({"C", "O"})
BASELINE_HHMM: Final = "04:00"


@dataclass
class _Symbol:
    last: str = "none"  # none | halt | resume | quote_resume | bad
    code: str | None = None
    reason: str | None = None
    at: dt.datetime | None = None  # the message's own time
    seq: int = 0  # arrival order of the last status message
    print_seq: int = 0  # arrival order of the last regular print
    print_at: dt.datetime | None = None
    luld: dict[str, Any] | None = None


@dataclass(frozen=True)
class HaltView:
    symbol: str
    state: State
    code: str | None
    reason: str | None
    since: dt.datetime | None
    quote_only: bool
    luld: dict[str, Any] | None
    why_unknown: str | None


@dataclass
class HaltBook:
    """Halt/LULD state for every symbol the `statuses` and `lulds` channels report."""

    _syms: dict[str, _Symbol] = field(default_factory=dict)
    _seq: int = 0
    _coverage_since: dt.datetime | None = None
    _acked: set[str] = field(default_factory=set)
    market_wide_level: str | None = None
    market_wide_at: dt.datetime | None = None
    bad_codes: int = 0

    # ---- coverage ----
    def on_disconnect(self) -> None:
        """Coverage is broken: every answer is `unknown` until the subscription is acknowledged again, and a symbol
        needs fresh evidence after it."""
        self._coverage_since = None
        self._acked.clear()
        for s in self._syms.values():  # a halt may have ended unseen: a symbol needs evidence again after coverage
            s.last, s.print_seq, s.print_at = "none", 0, None

    def on_subscription(self, statuses: bool, lulds: bool, now: dt.datetime) -> None:
        """The server's subscription acknowledgement. Coverage starts when both channels are subscribed."""
        require_aware(now, "now")
        for name, on in (("statuses", statuses), ("lulds", lulds)):
            if on:
                self._acked.add(name)
            else:
                self._acked.discard(name)
        if self._acked == {"statuses", "lulds"}:
            if self._coverage_since is None:
                self._coverage_since = now
        else:
            self._coverage_since = None

    @property
    def covered(self) -> bool:
        return self._coverage_since is not None

    # ---- messages ----
    def on_status(self, msg: dict[str, Any], now: dt.datetime) -> None:
        sym = str(msg.get("S", ""))
        if not sym:
            return
        code = str(msg.get("sc", ""))
        reason = str(msg.get("rc", "")) or None
        tape = str(msg.get("z", "")).upper()
        s = self._syms.setdefault(sym, _Symbol())
        self._seq += 1
        at = _msg_time(msg, now)
        rc = (reason or "").upper()
        if rc in MARKET_WIDE_CLEAR:
            self.market_wide_level, self.market_wide_at = None, at
        elif rc in MARKET_WIDE_REASONS:
            self.market_wide_level, self.market_wide_at = rc, at
        kind = self._classify(code, tape)
        if kind == "info":
            return
        s.seq, s.code, s.reason, s.at = self._seq, code, reason, at
        s.last = kind

    def _classify(self, code: str, tape: str) -> str:
        c = code.upper() if code.isalpha() else code
        cta_ok = tape in CTA_TAPES or tape not in UTP_TAPES
        utp_ok = tape in UTP_TAPES or tape not in CTA_TAPES
        if (cta_ok and c in CTA_HALT) or (utp_ok and c in UTP_HALT):
            return "halt"
        if (cta_ok and c in CTA_RESUME) or (utp_ok and c in UTP_RESUME):
            return "resume"
        if utp_ok and c in UTP_QUOTE_RESUME:
            return "quote_resume"
        if (cta_ok and c in INFORMATIONAL) or (utp_ok and c in INFORMATIONAL):
            return "info"
        self.bad_codes += 1
        return "bad"

    def on_luld(self, msg: dict[str, Any], now: dt.datetime) -> None:
        sym = str(msg.get("S", ""))
        if sym:
            s = self._syms.setdefault(sym, _Symbol())
            s.luld = {"up": msg.get("u"), "down": msg.get("d"), "indicator": msg.get("i"), "at": _msg_time(msg, now)}

    def on_print(self, symbol: str, now: dt.datetime) -> None:
        """A regular trade print on the SIP: the symbol was trading at that moment."""
        s = self._syms.setdefault(symbol, _Symbol())
        self._seq += 1
        s.print_seq, s.print_at = self._seq, now

    # ---- answers ----
    def view(self, symbol: str, now: dt.datetime) -> HaltView:
        s = self._syms.get(symbol)
        luld = s.luld if s else None
        if not self.covered:
            return HaltView(symbol, "unknown", None, None, None, False, luld, "HALT_FEED_NOT_COVERED")
        if s is None or s.last == "none":
            return self._silent(symbol, s, luld, now)
        if s.last == "halt":
            return HaltView(symbol, "halted", s.code, s.reason, s.at, False, luld, None)
        if s.last == "quote_resume":
            return HaltView(symbol, "halted", s.code, s.reason, s.at, True, luld, None)
        if s.last == "resume":
            return HaltView(symbol, "trading", s.code, s.reason, s.at, False, luld, None)
        return HaltView(symbol, "unknown", s.code, s.reason, s.at, False, luld, "HALT_CODE_UNKNOWN")

    def _silent(self, symbol: str, s: _Symbol | None, luld: dict[str, Any] | None, now: dt.datetime) -> HaltView:
        if s is not None and s.print_seq:
            return HaltView(symbol, "trading", None, None, s.print_at, False, luld, None)
        base = baseline(now)
        if self._coverage_since is not None and self._coverage_since <= base:
            return HaltView(symbol, "trading", None, None, self._coverage_since, False, luld, None)
        return HaltView(symbol, "unknown", None, None, None, False, luld, "HALT_NO_EVIDENCE")

    def market_wide(self) -> dict[str, Any]:
        return {
            "halted": self.market_wide_level is not None,
            "level": self.market_wide_level,
            "at": self.market_wide_at,
        }


def baseline(now: dt.datetime) -> dt.datetime:
    """04:00 ET of the New York day `now` falls on (UTC)."""
    day = require_aware(now).astimezone(ET).date()
    return et(day, BASELINE_HHMM).astimezone(dt.UTC)


def _msg_time(msg: dict[str, Any], default: dt.datetime) -> dt.datetime:
    raw = msg.get("t")
    try:
        t = dt.datetime.fromisoformat(str(raw).replace("Z", "+00:00"))
    except ValueError:
        return default
    return t.astimezone(dt.UTC) if t.tzinfo is not None else default
