"""The entitlement gate: SIP and OPRA must each answer 200, or the service pages and refuses to serve.

The probes are REST only (`feed=sip`, `feed=opra`): a stream probe would open a second connection and cost the
running service a 406. A 403 on any data-host route that carries quote, bar or snapshot data (every route but the
two in `rest.NON_GATING_ROUTES`) marks the entitlement lost at once (`lost()`); the gate stays closed until a later
probe answers 200 for both. A 403 on the news or corporate-actions route does not reach the gate.
"""

from __future__ import annotations

import datetime as dt
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from quantdesk_core.errors import FailClosedError

from quantdesk_market_data.errors import EntitlementError
from quantdesk_market_data.pages import Pages, page, recovered
from quantdesk_market_data.rest import DataRest


@dataclass
class ProbeResult:
    feed: str
    status: int | None
    code: str | None
    checked_at: dt.datetime

    def as_json(self) -> dict[str, Any]:
        return {"status": self.status, "code": self.code, "checked_at": self.checked_at.isoformat()}


def _status_of(e: Exception) -> tuple[int | None, str]:
    codes = getattr(e, "codes", ("PROBE_FAILED",))
    code = str(codes[0]) if codes else "PROBE_FAILED"
    tail = code.rsplit("_", 1)[-1]
    return (int(tail) if tail.isdigit() and len(tail) == 3 else None), code


@dataclass
class EntitlementGate:
    rest: DataRest
    pages: Pages | None = None
    now: Callable[[], dt.datetime] = lambda: dt.datetime.now(dt.UTC)
    sip: ProbeResult | None = None
    opra: ProbeResult | None = None
    _lost: bool = field(default=False, repr=False)
    page_hold: dt.timedelta = dt.timedelta(minutes=10)
    _page_lost_until: dt.datetime | None = field(default=None, repr=False)

    @property
    def page_lost_active(self) -> bool:
        """A priority-5 page was lost within the hold: the owner cannot be told, so nothing is served. A new loss
        restarts the hold; with none, the gate may reopen once the hold has passed and the probes answer 200."""
        return self._page_lost_until is not None and self.now() < self._page_lost_until

    def page_lost(self) -> None:
        self._page_lost_until = self.now() + self.page_hold

    @property
    def ok(self) -> bool:
        return (
            not self._lost
            and not self.page_lost_active
            and self.sip is not None
            and self.opra is not None
            and self.sip.status == 200
            and self.opra.status == 200
        )

    def lost(self) -> None:
        """A 403 on a gating data-host route: the entitlement cannot be trusted until a probe answers 200 again."""
        self._lost = True

    async def _one(self, feed: str, call: Callable[[], Any]) -> ProbeResult:
        try:
            status = await call()
            return ProbeResult(feed, int(status), None, self.now())
        except (
            FailClosedError
        ) as e:  # auth, 429, upstream, and BudgetExhausted when a 429 cooldown holds the next probe
            st, code = _status_of(e)
            return ProbeResult(feed, st, code, self.now())

    async def probe(self) -> bool:
        """Probe SIP and OPRA. True only when both answered 200."""
        self.sip = await self._one("sip", self.rest.probe_sip)
        self.opra = await self._one("opra", self.rest.probe_opra)
        self._lost = not (self.sip.status == 200 and self.opra.status == 200)
        if self.ok:
            recovered(self.pages, "md-entitlement", "ENTITLEMENT_LOST")
        else:
            page(self.pages, "md-entitlement", "ENTITLEMENT_LOST", 5)
        return self.ok

    def require(self) -> None:
        if self.page_lost_active:
            raise EntitlementError(
                "PAGE_LOST", "a priority-5 page was lost: nothing is served until the owner can be told"
            )
        if not self.ok:
            raise EntitlementError("ENTITLEMENT_NOT_VERIFIED", "SIP and OPRA have not both answered 200")

    def as_json(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "page_lost": self.page_lost_active,
            "sip": self.sip.as_json() if self.sip else None,
            "opra": self.opra.as_json() if self.opra else None,
        }
