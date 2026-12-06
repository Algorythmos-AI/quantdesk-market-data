# Ported from trading-lab-research@96b66c09 src/wt/options/chain.py (OCC, Contract, parse_occ, FUTURE_QUOTE_S, _num, _when); changes: no contract selection or modelling (engines own that), a symbol check for the HTTP API, aware times only.
"""OCC option symbols, and the small parsers the quote paths share."""

from __future__ import annotations

import datetime as dt
import math
import re
from dataclasses import dataclass
from typing import Any, Final

OCC: Final = re.compile(r"(?P<root>[A-Z]{1,6})(?P<yy>\d{2})(?P<mm>\d{2})(?P<dd>\d{2})(?P<cp>[CP])(?P<k>\d{8})")
STOCK_SYMBOL: Final = re.compile(r"[A-Z]{1,6}(?:\.[A-Z]{1,2})?")

# A quote stamped more than this ahead of the host clock is refused, not counted fresh (#725).
FUTURE_QUOTE_S: Final = 2.0


@dataclass(frozen=True)
class Contract:
    symbol: str
    root: str
    expiry: dt.date
    side: str  # call | put
    strike: float


def parse_occ(symbol: str) -> Contract | None:
    """A standard contract symbol, or None (an adjusted contract has a digit in its root and is left out)."""
    m = OCC.fullmatch(symbol) if isinstance(symbol, str) else None
    if m is None:
        return None
    try:
        exp = dt.date(2000 + int(m["yy"]), int(m["mm"]), int(m["dd"]))
    except ValueError:
        return None
    return Contract(symbol, m["root"], exp, "call" if m["cp"] == "C" else "put", int(m["k"]) / 1000)


def is_stock_symbol(symbol: object) -> bool:
    return isinstance(symbol, str) and STOCK_SYMBOL.fullmatch(symbol) is not None


def num(v: Any) -> float | None:
    """A finite number, or None. A bool is not a number."""
    if isinstance(v, bool):
        return None
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return f if math.isfinite(f) else None


def when(t: Any) -> dt.datetime | None:
    """An RFC 3339 time WITH an offset as an aware UTC datetime; None for anything else (a naive time is no time)."""
    try:
        at = dt.datetime.fromisoformat(str(t).replace("Z", "+00:00"))
    except ValueError:
        return None
    return at.astimezone(dt.UTC) if at.tzinfo is not None else None
