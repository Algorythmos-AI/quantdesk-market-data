# Ported from trading-lab-research@96b66c09 src/wt/data/feeds.py; changes: core FailClosedErrors with codes, PAUSED_FEEDS (iex, indicative) for stocks and options, only sip and opra accepted, unknown data paths refused, stream URL guard.
"""Every Alpaca market-data request names its feed, and only a feed this platform allows (B9, #718, #720).

When a request leaves `feed` out, Alpaca uses "the best one the subscription allows": IEX on the free plan, SIP on a
paid one, IEX again when the subscription lapses. A request without a feed changes its data source with the plan, with
no code change and no record. `require_feed` refuses such a request before it is sent. It never chooses a feed.

  * Stocks take `sip` only. Options take `opra` only.
  * `PAUSED_FEEDS = ("iex", "indicative")` is checked first, for stocks AND options: a request that names a paused feed
    raises `FeedPaused` before anything is sent, and nothing asks another feed instead (no fallback, #718/#720).
  * A data-host path that is not known to take no feed (stock and option metadata, corporate actions) is refused
    when it names no feed, so a new endpoint cannot slip past the rule.
  * `require_stream_url` applies the same rule to the websocket URL: `/v2/sip` and `/v1beta1/opra` only.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from urllib.parse import parse_qsl, unquote, urlsplit

from quantdesk_market_data.errors import FeedNotNamed, FeedPaused

DATA_HOST = "data.alpaca.markets"
STREAM_HOST = "stream.data.alpaca.markets"
PAUSED_FEEDS: tuple[str, ...] = ("iex", "indicative")
STOCK_FEED = "sip"
OPTION_FEED = "opra"

_STOCK = re.compile(r"^/v2/stocks/")
_OPTION = re.compile(r"^/v1beta1/options/")
# The exact routes that take no feed, matched case-sensitively and in full: a ticker is a path segment too, and
# `/v2/stocks/META/quotes/latest` must not read as the metadata route.
_NO_FEED = re.compile(
    r"/v2/stocks/meta/(?:conditions/(?:trade|quote)|exchanges)"
    r"|/v1beta1/options/meta/(?:conditions/(?:trade|quote)|exchanges)"
    r"|/v1/corporate-actions"
    r"|/v1beta1/news"
)
SIP_STREAM_PATH = "/v2/sip"
OPRA_STREAM_PATH = "/v1beta1/opra"


def _text(v: object) -> str | None:
    if isinstance(v, str):
        return v
    if isinstance(v, bytes | bytearray):
        return bytes(v).decode("utf-8", "replace")
    return None


def _split(url: object) -> tuple[str, str, str] | None:
    text = _text(url)
    if text is None:
        return None
    try:
        u = urlsplit(text.strip())
        host = (u.hostname or "").rstrip(".").lower()
    except ValueError:
        return None
    return host, re.sub(r"/{2,}", "/", unquote(u.path)), u.query


def _param_feeds(params: object) -> list[object] | None:
    """Every value given for `feed` (any key case) in `params`; None when `params` cannot be read."""
    if params is None:
        return []
    try:
        if isinstance(params, str | bytes | bytearray):
            pairs: list[tuple[object, object]] = list(parse_qsl(_text(params) or "", keep_blank_values=True))
        elif isinstance(params, Mapping):
            pairs = list(params.items())
        else:
            pairs = [(k, v) for k, v in params]  # type: ignore[attr-defined]
    except (TypeError, ValueError):
        return None
    out: list[object] = []
    for k, v in pairs:
        if (_text(k) or "").lower() == "feed":
            out += list(v) if isinstance(v, list | tuple) else [v]
    return out


def feed_for_path(path: str) -> str | None:
    """The one feed a data path takes (`sip`, `opra`), or None for a path known to take none."""
    exact = re.sub(r"/{2,}", "/", unquote(path)).rstrip("/")
    if _NO_FEED.fullmatch(exact):
        return None
    p = exact.lower()
    if _STOCK.match(p):
        return STOCK_FEED
    if _OPTION.match(p):
        return OPTION_FEED
    raise FeedNotNamed("DATA_PATH_UNKNOWN", "a data-host path that is not known to take no feed")


def require_feed(url: object, params: object) -> str | None:
    """Raise unless a request to `url` names its one allowed feed. Returns the feed, or None for a no-feed path.

    Requests to other hosts pass untouched (a calendar source, which gets no credential). A
    paused feed named anywhere in the request raises FeedPaused, whatever the path."""
    parts = _split(url)
    if parts is None:
        if DATA_HOST in (_text(url) or "").lower():
            raise FeedNotNamed("FEED_URL_UNREADABLE", "the data request's URL cannot be read")
        return None
    host, path, query = parts
    given = _param_feeds(params)
    if given is None:
        raise FeedNotNamed("FEED_PARAMS_UNREADABLE", "the data request's params cannot be read")
    named = [(_text(v) or "").strip().lower() if isinstance(v, str | bytes | bytearray) else v for v in given]
    named += [v.strip().lower() for k, v in parse_qsl(query, keep_blank_values=True) if k.lower() == "feed"]
    paused = [v for v in named if isinstance(v, str) and v in PAUSED_FEEDS]
    paused += [
        seg.lower() for seg in path.split("/") if seg.lower() in PAUSED_FEEDS
    ]  # a feed in the path itself (/v3/stocks/iex/...)
    if paused:
        raise FeedPaused("FEED_PAUSED", f"the {paused[0]} feed is paused")
    if host != DATA_HOST:
        return None
    want = feed_for_path(path)
    if want is None:
        return None
    strs = [v for v in named if isinstance(v, str)]
    if len(strs) != len(named) or not strs or len(set(strs)) > 1 or strs[0] != want:
        raise FeedNotNamed("FEED_NOT_NAMED", f"a data request must name feed {want}")
    return want


def require_stream_url(url: str) -> str:
    """The stream's feed (`sip` or `opra`), or a refusal: no other feed's URL, and no test stream, is ever opened."""
    parts = _split(url)
    if parts is None:
        raise FeedNotNamed("STREAM_URL_UNREADABLE")
    host, path, _query = parts
    path = path.lower()
    last = path.rstrip("/").rsplit("/", 1)[-1]
    if last in PAUSED_FEEDS:
        raise FeedPaused("FEED_PAUSED", f"the {last} stream is paused")
    if host != STREAM_HOST:
        raise FeedNotNamed("STREAM_HOST_REFUSED")
    if path.rstrip("/") == SIP_STREAM_PATH:
        return STOCK_FEED
    if path.rstrip("/") == OPRA_STREAM_PATH:
        return OPTION_FEED
    raise FeedNotNamed("STREAM_FEED_REFUSED", "only /v2/sip and /v1beta1/opra are opened")
