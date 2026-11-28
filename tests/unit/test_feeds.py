"""#718 / #720: SIP and OPRA only, always named, IEX and indicative refused before any request, no fallback."""

from __future__ import annotations

import httpx
import pytest
from hypothesis import given
from hypothesis import strategies as st
from quantdesk_core.errors import FailClosedError

from quantdesk_market_data.errors import FeedNotNamed, FeedPaused
from quantdesk_market_data.feeds import PAUSED_FEEDS, require_feed, require_stream_url
from tests.helpers import MockData, RecordingPages, make_rest

DATA = "https://data.alpaca.markets"


def test_paused_feeds_are_iex_and_indicative() -> None:
    assert PAUSED_FEEDS == ("iex", "indicative")


async def test_718_iex_stock_request_refused_before_any_request() -> None:
    mock = MockData()
    rest = make_rest(mock)
    with pytest.raises(FeedPaused):
        await rest.stock_latest_quote("AAPL", feed="iex")
    assert mock.requests == []  # nothing was sent
    assert rest.budget.granted_total == 0  # and no token was spent


async def test_720_indicative_option_request_refused_before_any_request() -> None:
    mock = MockData()
    rest = make_rest(mock)
    with pytest.raises(FeedPaused):
        await rest.option_latest_quotes(["AAPL261218C00200000"], feed="indicative")
    assert mock.requests == []


async def test_718_720_no_fallback_to_another_feed_after_a_refusal() -> None:
    mock = MockData()
    rest = make_rest(mock)
    for call in (
        lambda: rest.stock_latest_quote("AAPL", feed="IEX"),
        lambda: rest.option_latest_quotes(["AAPL261218C00200000"], feed="Indicative"),
        lambda: rest.stock_bars(["AAPL"], "1Day", "2026-01-01", "2026-02-01", "raw", feed="iex"),
    ):
        with pytest.raises(FeedPaused):
            await call()
    assert mock.requests == []  # no second request on sip or opra was made to make up for it


async def test_an_allowed_request_names_its_feed_on_the_wire() -> None:
    mock = MockData(
        lambda r: httpx.Response(200, json={"quote": {"t": "2026-11-30T15:00:00Z", "bp": 1, "ap": 2, "bs": 1, "as": 1}})
    )
    rest = make_rest(mock)
    await rest.stock_latest_quote("AAPL")
    assert mock.requests[0].url.params["feed"] == "sip"


@pytest.mark.parametrize(
    "url",
    [
        f"{DATA}/v2/stocks/AAPL/quotes/latest",
        f"{DATA}/v2/stocks/bars",
        f"{DATA}/v1beta1/options/quotes/latest",
        f"{DATA}/v1beta1/options/snapshots/SPY",
        f"{DATA}/v2/stocks/auctions",
    ],
)
def test_a_data_request_without_a_feed_is_refused(url: str) -> None:
    with pytest.raises(FeedNotNamed):
        require_feed(url, {"symbols": "AAPL"})
    with pytest.raises(FeedNotNamed):
        require_feed(url, None)


@pytest.mark.parametrize("feed", ["delayed_sip", "boats", "overnight", "otc", "test", "", "opra"])
def test_a_stock_request_with_a_feed_other_than_sip_is_refused(feed: str) -> None:
    with pytest.raises(FeedNotNamed):
        require_feed(f"{DATA}/v2/stocks/AAPL/quotes/latest", {"feed": feed})


@pytest.mark.parametrize("feed", ["sip", "delayed", ""])
def test_an_option_request_with_a_feed_other_than_opra_is_refused(feed: str) -> None:
    with pytest.raises(FeedNotNamed):
        require_feed(f"{DATA}/v1beta1/options/quotes/latest", {"feed": feed})


@pytest.mark.parametrize("ticker", ["META", "meta", "Meta"])
def test_718_a_ticker_named_meta_is_a_stock_and_needs_its_feed(ticker: str) -> None:
    """`/v2/stocks/META/...` must not read as the `/v2/stocks/meta/...` metadata routes (a no-feed path)."""
    for tail in ("quotes/latest", "trades/latest", "bars", "snapshot", "quotes"):
        url = f"{DATA}/v2/stocks/{ticker}/{tail}"
        with pytest.raises(FeedNotNamed):
            require_feed(url, None)
        with pytest.raises(FeedPaused):
            require_feed(url, {"feed": "iex"})
        assert require_feed(url, {"feed": "sip"}) == "sip"


def test_only_the_exact_metadata_routes_take_no_feed() -> None:
    for ok in (
        "/v2/stocks/meta/conditions/trade",
        "/v2/stocks/meta/conditions/quote",
        "/v2/stocks/meta/exchanges",
        "/v1beta1/options/meta/exchanges",
        "/v1/corporate-actions",
    ):
        assert require_feed(f"{DATA}{ok}", {"tape": "A"}) is None
    for bad in (
        "/v2/stocks/meta",
        "/v2/stocks/meta/anything",
        "/v2/stocks/meta/quotes/latest",
        "/v2/stocks/META/exchanges",
    ):
        with pytest.raises(FeedNotNamed):
            require_feed(f"{DATA}{bad}", None)


def test_the_paused_feed_is_refused_wherever_it_is_named() -> None:
    for url, params in [
        (f"{DATA}/v2/stocks/AAPL/quotes/latest?feed=iex", None),
        (f"{DATA}/v2/stocks/AAPL/quotes/latest", [("feed", "IEX")]),
        (f"{DATA}/v2/stocks/AAPL/quotes/latest", "feed=iex"),
        (f"{DATA}/v1beta1/options/quotes/latest", {"FEED": "indicative"}),
        (f"{DATA}/v2/stocks/meta/exchanges", {"feed": "iex"}),  # even a path that takes no feed
        (f"{DATA}/v9/never/heard/of/it", {"feed": "iex"}),
        (f"{DATA}/v3/stocks/iex/snapshots", {"symbols": "AAPL"}),  # the feed named in the path
        (f"{DATA}/v3/stocks/IEX/snapshots", None),
        ("https://other.example/anything", {"feed": "indicative"}),
    ]:
        with pytest.raises(FeedPaused):
            require_feed(url, params)


def test_two_different_feeds_in_one_request_are_refused() -> None:
    with pytest.raises(FeedNotNamed):
        require_feed(f"{DATA}/v2/stocks/AAPL/quotes/latest?feed=sip", {"feed": "delayed_sip"})


def test_a_data_path_not_known_to_take_no_feed_is_refused() -> None:
    with pytest.raises(FeedNotNamed):
        require_feed(f"{DATA}/v9/new/endpoint", {})
    with pytest.raises(
        FeedNotNamed
    ):  # the v3 snapshots path carries the feed in the path: not a path this service uses
        require_feed(f"{DATA}/v3/stocks/sip/snapshots", {"symbols": "AAPL"})


def test_metadata_paths_and_other_hosts_pass_without_a_feed() -> None:
    assert require_feed(f"{DATA}/v2/stocks/meta/conditions/trade", {"tape": "A"}) is None
    assert require_feed("https://api.alpaca.markets/v2/calendar", {"start": "2026-11-30"}) is None


def test_an_unreadable_data_request_is_refused() -> None:
    with pytest.raises(FeedNotNamed):
        require_feed(f"{DATA}/v2/stocks/AAPL/quotes/latest", 5)
    with pytest.raises(FeedNotNamed):
        require_feed(b"https://data.alpaca.markets:bad/v2/stocks/AAPL", {})


@pytest.mark.parametrize(
    ("url", "feed"),
    [
        ("wss://stream.data.alpaca.markets/v2/sip", "sip"),
        ("wss://stream.data.alpaca.markets/v1beta1/opra", "opra"),
    ],
)
def test_only_the_sip_and_opra_stream_urls_are_accepted(url: str, feed: str) -> None:
    assert require_stream_url(url) == feed


@pytest.mark.parametrize(
    "url",
    [
        "wss://stream.data.alpaca.markets/v2/iex",
        "wss://stream.data.alpaca.markets/v1beta1/indicative",
        "wss://stream.data.alpaca.markets/v2/test",
        "wss://stream.data.alpaca.markets/v2/delayed_sip",
        "wss://stream.data.sandbox.alpaca.markets/v2/sip",
        "wss://example.com/v2/sip",
    ],
)
def test_every_other_stream_url_is_refused(url: str) -> None:
    with pytest.raises(FailClosedError):
        require_stream_url(url)


@given(st.text(max_size=12))
def test_property_only_the_expected_feed_ever_passes(feed: str) -> None:
    for path, want in (("/v2/stocks/AAPL/quotes/latest", "sip"), ("/v1beta1/options/quotes/latest", "opra")):
        try:
            got = require_feed(f"{DATA}{path}", {"feed": feed})
        except FeedNotNamed:
            assert feed.strip().lower() != want
        else:
            assert got == want
            assert feed.strip().lower() == want


async def test_budget_is_untouched_by_a_refused_feed() -> None:
    pages = RecordingPages()
    rest = make_rest(MockData(), pages)
    with pytest.raises(FeedPaused):
        await rest.stock_latest_quote("AAPL", feed="iex")
    assert rest.budget.snapshot()["used_last_min"] == 0
