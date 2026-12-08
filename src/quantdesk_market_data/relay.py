"""Read-only relays served by execution on qd-internal (it alone may reach the trading host): the option contracts
list (`/v2/options/contracts`) and the broker clock (`/v2/clock`). Plain http is allowed only for hosts in the
internal allowlist (default `execution`), no credential is ever sent, and an absent relay is a refusal, never a guess.

The relay contract (what execution serves, GET only):
  {contracts_url}?expiration_date_gte=&expiration_date_lte=&type=&strike_price_gte=&strike_price_lte=&limit=&page_token=
                 the body of Alpaca's `/v2/options/contracts`: {option_contracts: [...], next_page_token}.
                 `contracts_url` holds `{root}`, filled with the underlying: execution's path is
                 `/option/contracts/{root}` (it adds `underlying_symbols` itself).
  {clock_url}                              the body of Alpaca's `/v2/clock`: {timestamp, is_open, next_open, next_close}
"""

from __future__ import annotations

import datetime as dt
from collections.abc import Collection, Mapping
from typing import Any, Final
from urllib.parse import urlsplit, urlunsplit

import httpx
from quantdesk_core.errors import FailClosedError

from quantdesk_market_data.calendar_source import check_url
from quantdesk_market_data.errors import UpstreamError
from quantdesk_market_data.occ import when
from quantdesk_market_data.offload import json_of

MAX_PAGES: Final = 20


class AssetsUnavailable(FailClosedError):
    """No relay for the assets list is configured or reachable. Nothing is guessed."""


class ContractsUnavailable(FailClosedError):
    """No relay for the contracts list is configured or reachable. Nothing is guessed."""


def clock_url_of(calendar_url: str | None) -> str | None:
    """`/clock` on the same host as the calendar relay (`http://execution:8000/calendar` -> `.../clock`)."""
    if not calendar_url:
        return None
    u = urlsplit(calendar_url)
    return urlunsplit((u.scheme, u.netloc, u.path.rsplit("/", 1)[0] + "/clock", "", ""))


class Relay:
    def __init__(
        self,
        contracts_url: str | None,
        clock_url: str | None,
        *,
        assets_url: str | None = None,
        internal_hosts: Collection[str] = (),
        client: httpx.AsyncClient | None = None,
    ) -> None:
        self.contracts_url = check_url(contracts_url, internal_hosts) if contracts_url else None
        self.clock_url = check_url(clock_url, internal_hosts) if clock_url else None
        self.assets_url = check_url(assets_url, internal_hosts) if assets_url else None
        self._client = client or httpx.AsyncClient(timeout=10.0, follow_redirects=False)

    async def aclose(self) -> None:
        await self._client.aclose()

    async def broker_time(self) -> dt.datetime | None:
        """The broker's own clock from the relay, aware UTC; None when there is no relay or it does not answer."""
        if self.clock_url is None:
            return None
        try:
            r = await self._client.get(self.clock_url)
            doc = r.json() if r.status_code == 200 else None
        except (httpx.HTTPError, ValueError):
            return None
        return when(doc.get("timestamp")) if isinstance(doc, dict) else None

    async def assets(self, params: Mapping[str, str]) -> list[dict[str, Any]]:
        """The body of Alpaca's `/v2/assets` (a JSON list) through execution's relay."""
        if self.assets_url is None:
            raise AssetsUnavailable("ASSETS_UNAVAILABLE", "no assets relay is configured")
        try:
            r = await self._client.get(self.assets_url, params=dict(params))
        except httpx.HTTPError:
            raise AssetsUnavailable("ASSETS_UNAVAILABLE", "the relay is unreachable") from None
        if r.status_code != 200:
            raise AssetsUnavailable("ASSETS_UNAVAILABLE", f"the relay answered {r.status_code}")
        try:
            doc = await json_of(r)
        except ValueError:
            raise UpstreamError("UPSTREAM_NOT_JSON") from None
        if not isinstance(doc, list):
            raise UpstreamError("UPSTREAM_SHAPE", "assets is not a list")
        return [x for x in doc if isinstance(x, dict) and isinstance(x.get("symbol"), str)]

    async def contracts(self, root: str, params: Mapping[str, str]) -> list[dict[str, Any]]:
        if self.contracts_url is None:
            raise ContractsUnavailable("CONTRACTS_UNAVAILABLE", "no contracts relay is configured")
        out: list[dict[str, Any]] = []
        url = self.contracts_url.replace("{root}", root)
        q = {k: v for k, v in params.items() if k != "underlying_symbols"}
        for _ in range(MAX_PAGES):
            try:
                r = await self._client.get(url, params=q)
            except httpx.HTTPError:
                raise ContractsUnavailable("CONTRACTS_UNAVAILABLE", "the relay is unreachable") from None
            if r.status_code != 200:
                raise ContractsUnavailable("CONTRACTS_UNAVAILABLE", f"the relay answered {r.status_code}")
            try:
                doc = await json_of(r)
            except ValueError:
                raise UpstreamError("UPSTREAM_NOT_JSON") from None
            rows = doc.get("option_contracts") if isinstance(doc, dict) else None
            if not isinstance(rows, list):
                raise UpstreamError("UPSTREAM_SHAPE", "no option_contracts list")
            out += [x for x in rows if isinstance(x, dict)]
            token = doc.get("next_page_token")
            if not token:
                return out
            q["page_token"] = str(token)
        raise UpstreamError("UPSTREAM_TOO_MANY_PAGES")
