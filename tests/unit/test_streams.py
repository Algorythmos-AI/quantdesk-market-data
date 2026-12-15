"""The two stream clients: one connection each, the 406 rule, reconnect with backoff, subscriptions, halts feed."""

from __future__ import annotations

import asyncio
import json
from typing import Any

import msgpack
import pytest

from quantdesk_market_data.errors import FeedNotNamed, FeedPaused
from quantdesk_market_data.state import MarketState
from quantdesk_market_data.streams import (
    Backoff,
    JsonCodec,
    MsgpackCodec,
    StreamClient,
    opra_client,
    sip_client,
)
from tests.helpers import KEY, SECRET, Events, FakeSocket, RecordingPages, ScriptedConnect, Sleeps, jload, wait_until

CONNECTED = [{"T": "success", "msg": "connected"}]
AUTHED = [{"T": "success", "msg": "authenticated"}]
E406 = [{"T": "error", "code": 406, "msg": "connection limit exceeded"}]


def sip(
    sockets: list[FakeSocket], handler: Any = None, pages: RecordingPages | None = None, **kw: Any
) -> tuple[StreamClient, ScriptedConnect, Sleeps, Events]:
    ev = Events()
    conn, sleeps = ScriptedConnect(sockets), Sleeps()
    c = sip_client(
        KEY, SECRET, handler or ev, pages, connect=conn, sleep=sleeps, backoff=Backoff(rng=lambda: 1.0), **kw
    )
    return c, conn, sleeps, ev


async def run_until(c: StreamClient, pred: Any) -> None:
    task = asyncio.create_task(c.run())
    try:
        await wait_until(pred)
    finally:
        await c.stop()
        await asyncio.wait_for(task, 5)


async def test_the_406_rule_pages_closes_backs_off_and_never_opens_a_second_connection() -> None:
    pages = RecordingPages()
    socks = [
        FakeSocket([CONNECTED, AUTHED, E406]),
        FakeSocket([CONNECTED, AUTHED, E406]),
        FakeSocket([CONNECTED, AUTHED, []]),
    ]
    c, conn, sleeps, ev = sip(socks, pages=pages)
    await run_until(c, lambda: len(conn.issued) >= 3)
    assert not conn.overlap and conn.max_open == 1  # never two sockets open at once
    assert socks[0].closed and socks[1].closed  # each 406 socket was closed before the next attempt
    assert "md-stream-sip-406" in pages.fired_keys()
    assert all(p[3] == 5 for p in pages.fired if p[0].endswith("406"))
    assert sleeps.waits[0] >= 300 and sleeps.waits[1] >= 2 * 300  # a long, doubling wait, not a quick retry
    assert ev.down[0] == ("sip", "STREAM_406")


async def test_a_406_on_the_opra_stream_is_the_same_rule_in_msgpack() -> None:
    pages = RecordingPages()
    codec = MsgpackCodec()
    socks = [FakeSocket([CONNECTED, AUTHED, E406], codec), FakeSocket([CONNECTED, AUTHED, []], codec)]
    ev, conn, sleeps = Events(), ScriptedConnect(socks), Sleeps()
    c = opra_client(KEY, SECRET, ev, pages, connect=conn, sleep=sleeps)
    await run_until(c, lambda: len(conn.issued) >= 2)
    assert not conn.overlap and conn.max_open == 1
    assert "md-stream-opra-406" in pages.fired_keys() and sleeps.waits[0] >= 300


async def test_a_406_arriving_in_the_middle_of_the_stream_is_handled_the_same_way() -> None:
    pages = RecordingPages()
    socks = [FakeSocket([CONNECTED, AUTHED, [], E406]), FakeSocket([CONNECTED, AUTHED, []])]
    c, conn, sleeps, _ = sip(socks, pages=pages)
    await run_until(c, lambda: len(conn.issued) >= 2)
    assert not conn.overlap and sleeps.waits[0] >= 300 and "md-stream-sip-406" in pages.fired_keys()


async def test_reconnect_after_a_close_uses_exponential_backoff_and_one_socket() -> None:
    socks = [FakeSocket([CONNECTED, AUTHED, [], "close"]) for _ in range(4)] + [FakeSocket([CONNECTED, AUTHED, []])]
    c, conn, sleeps, ev = sip(socks)
    await run_until(c, lambda: len(conn.issued) >= 5)
    assert not conn.overlap and conn.max_open == 1
    assert sleeps.waits[:4] == [1.0, 2.0, 4.0, 8.0]  # base 1 s, doubling, jitter pinned
    assert [d[1] for d in ev.down[:4]] == ["STREAM_CLOSED"] * 4


async def test_the_backoff_is_capped_and_jittered() -> None:
    b = Backoff(base=1, cap=60, rng=lambda: 0.0)
    assert b.delay(0) == 0.5 and b.delay(20) == 30.0
    assert Backoff(rng=lambda: 1.0).delay(20) == 60.0


async def test_a_refused_connect_is_retried_with_backoff_not_in_a_tight_loop() -> None:
    c, _, sleeps, _ = sip([])  # connect raises OSError every time
    task = asyncio.create_task(c.run())
    await wait_until(lambda: len(sleeps.waits) >= 3)
    await c.stop()
    await asyncio.wait_for(task, 5)
    assert sleeps.waits[:3] == [1.0, 2.0, 4.0]


async def test_auth_is_by_message_and_the_stream_subscribes_to_statuses_and_lulds_for_all_symbols() -> None:
    sock = FakeSocket([CONNECTED, AUTHED, []])
    c, conn, _, ev = sip([sock])
    await run_until(c, lambda: bool(ev.up))
    assert conn.urls == ["wss://stream.data.alpaca.markets/v2/sip"]  # no credentials in the URL
    assert sock.sent[0] == {"action": "auth", "key": "test-key-id", "secret": "test-secret"}
    subs = {k: v for m in sock.sent[1:] for k, v in m.items() if k != "action"}
    assert subs == {"lulds": ["*"], "statuses": ["*"]}
    assert conn.headers[0] == {"Content-Type": "application/json"}


async def test_a_demand_driven_symbol_is_subscribed_live_and_again_after_a_reconnect() -> None:
    s1 = FakeSocket([CONNECTED, AUTHED, [], "close"])
    s1.script = [CONNECTED, AUTHED]  # then blocks until we add a symbol
    s2 = FakeSocket([CONNECTED, AUTHED, []])
    c, conn, _, ev = sip([s1, s2])
    task = asyncio.create_task(c.run())
    await wait_until(lambda: bool(ev.up))
    await c.want("quotes", ["AMD"])
    assert {"action": "subscribe", "quotes": ["AMD"]} in s1.sent
    s1.script.append("close")
    s1.blocked.set()
    await wait_until(lambda: len(conn.issued) == 2 and bool(s2.sent))
    assert {"action": "subscribe", "quotes": ["AMD"]} in s2.sent  # the wanted set is restored on reconnect
    await c.stop()
    await asyncio.wait_for(task, 5)
    assert not conn.overlap


async def test_the_client_refuses_a_stream_url_for_a_paused_or_unknown_feed() -> None:
    kw: dict[str, Any] = {
        "key_id": KEY,
        "secret_key": SECRET,
        "codec": JsonCodec(),
        "handler": Events(),
        "channels": ("quotes",),
    }
    with pytest.raises(FeedPaused):
        StreamClient(name="x", url="wss://stream.data.alpaca.markets/v2/iex", **kw)
    with pytest.raises(FeedPaused):
        StreamClient(name="x", url="wss://stream.data.alpaca.markets/v1beta1/indicative", **kw)
    with pytest.raises(FeedNotNamed):
        StreamClient(name="x", url="wss://stream.data.alpaca.markets/v2/test", **kw)


async def test_a_409_insufficient_subscription_tells_the_gate_and_waits_long() -> None:
    pages = RecordingPages()
    socks = [
        FakeSocket([CONNECTED, [{"T": "error", "code": 409, "msg": "insufficient subscription"}]]),
        FakeSocket([CONNECTED, AUTHED, []]),
    ]
    c, conn, sleeps, ev = sip(socks, pages=pages)
    await run_until(c, lambda: len(conn.issued) >= 2)
    assert ev.lost == ["sip"] and sleeps.waits[0] >= 300 and "md-stream-sip-409" in pages.fired_keys()


async def test_a_402_auth_failure_pages_and_waits_long() -> None:
    pages = RecordingPages()
    socks = [
        FakeSocket([CONNECTED, [{"T": "error", "code": 402, "msg": "auth failed"}]]),
        FakeSocket([CONNECTED, AUTHED, []]),
    ]
    c, conn, sleeps, _ = sip(socks, pages=pages)
    await run_until(c, lambda: len(conn.issued) >= 2)
    assert sleeps.waits[0] >= 300 and "md-stream-sip-402" in pages.fired_keys()


async def test_a_405_symbol_limit_error_keeps_the_connection_and_pages() -> None:
    pages = RecordingPages()
    sock = FakeSocket(
        [CONNECTED, AUTHED, [], [{"T": "error", "code": 405, "msg": "symbol limit exceeded"}], [{"T": "q", "S": "AMD"}]]
    )
    c, conn, _, ev = sip([sock], pages=pages)
    await run_until(c, lambda: ev.events)
    assert len(conn.issued) == 1 and "md-stream-sip-405" in pages.fired_keys()


async def test_opra_is_msgpack_never_subscribes_star_to_quotes_and_caps_quote_symbols() -> None:
    codec = MsgpackCodec()
    sock = FakeSocket([CONNECTED, AUTHED], codec)
    ev, conn = Events(), ScriptedConnect([sock])
    c = opra_client(KEY, SECRET, ev, None, connect=conn, sleep=Sleeps())
    task = asyncio.create_task(c.run())
    await wait_until(lambda: bool(ev.up))
    assert conn.urls == ["wss://stream.data.alpaca.markets/v1beta1/opra"]
    assert conn.headers[0] == {"Content-Type": "application/msgpack"}
    assert sock.sent[0]["action"] == "auth"
    await c.want("quotes", ["*"])
    assert c.desired().get("quotes") is None  # `*` is refused for option quotes (413): never sent
    syms = [f"AAPL261218C{i:08d}" for i in range(1, 1001)]
    evicted = await c.want("quotes", syms)
    assert len(evicted) == 1000 - 950 and evicted[0] == syms[0]  # the least recently wanted go first
    assert len(c.desired()["quotes"]) == 950
    assert {"action": "unsubscribe", "quotes": evicted} in sock.sent
    with pytest.raises(ValueError, match="not available"):
        await c.want("bars", ["AAPL"])  # no bars on the option stream (410)
    await c.stop()
    await asyncio.wait_for(task, 5)


async def test_recorded_sip_session_drives_halt_and_quote_state() -> None:
    from tests.helpers import T0

    frames = jload("sip_session.json")["frames"]
    sock = FakeSocket(frames)
    state = MarketState(now=lambda: T0)
    c, conn, _, _ = sip([sock], handler=state)
    task = asyncio.create_task(c.run())
    await wait_until(lambda: state.halts.market_wide()["halted"])
    assert not conn.overlap
    assert state.stock_quotes["AMD"].bid == 91.95
    assert state.stock_trades["AMD"].conditions == ("Z",)  # the last print was the out-of-sequence one
    assert state.halts.view("ZZZZ", T0).state == "trading"  # H, then Q (quote only), then T
    luld = state.halts.view("AMD", T0).luld
    assert luld is not None and luld["up"] == 96.5
    assert state.halts.market_wide()["level"] == "1"
    await c.stop()  # a stop is a disconnect: coverage ends and the answers go back to unknown
    await asyncio.wait_for(task, 5)
    assert state.halts.view("ZZZZ", T0).state == "unknown"


async def test_a_msgpack_timestamp_extension_becomes_the_rfc3339_string_json_uses() -> None:
    import msgpack

    ts = msgpack.Timestamp(seconds=1_796_050_800, nanoseconds=897_261_568)
    frame = msgpack.packb(
        [{"T": "q", "S": "AAPL261218C00200000", "t": ts, "bp": 9.46, "ap": 9.66, "bs": 5, "as": 6, "c": "A"}],
        datetime=False,
    )
    doc = MsgpackCodec().decode(bytes(frame))[0]
    assert doc["t"] == "2026-11-30T15:00:00.897261568Z"
    state = MarketState(now=lambda: __import__("tests.helpers", fromlist=["T0"]).T0)
    state.on_events("opra", [doc], __import__("tests.helpers", fromlist=["T0"]).T0)
    q = state.option_quotes["AAPL261218C00200000"]
    assert q.ts is not None and q.ts.isoformat() == "2026-11-30T15:00:00.897261+00:00"  # not "no time"


async def test_an_unknown_msgpack_extension_and_raw_bytes_are_plain_values_never_objects() -> None:
    import msgpack

    frame = msgpack.packb({"T": "q", "x": msgpack.ExtType(5, b"\x01"), "b": b"\x00\xff"}, datetime=False)
    doc = MsgpackCodec().decode(bytes(frame))[0]
    assert doc["x"] == "ext:5" and doc["b"] == "00ff"


async def test_recorded_opra_session_in_msgpack_drives_option_quote_state() -> None:
    from tests.helpers import T0

    frames = jload("opra_session.json")["frames"]
    codec = MsgpackCodec()
    sock = FakeSocket(frames, codec)
    state = MarketState(now=lambda: T0)
    ev, conn = None, ScriptedConnect([sock])
    c = opra_client(KEY, SECRET, state, None, connect=conn, sleep=Sleeps())
    await run_until(c, lambda: "AAPL261218C00200000" in state.option_trades)
    q = state.option_quotes["AAPL261218C00200000"]
    assert (q.bid, q.ask, q.bid_size) == (9.46, 9.66, 53) and q.kind == "option"
    assert ev is None


async def test_an_unexpected_handler_failure_is_a_reconnect_not_a_dead_stream() -> None:
    class Boom(Events):
        def on_events(
            self, stream: str, events: list[dict[str, Any]], recv: Any, size: int = 0, frame: Any = None
        ) -> None:
            raise RuntimeError("bug")

    pages = RecordingPages()
    socks = [FakeSocket([CONNECTED, AUTHED, [], [{"T": "q", "S": "A"}]]), FakeSocket([CONNECTED, AUTHED, []])]
    c, conn, sleeps, _ = sip(socks, handler=Boom(), pages=pages)
    await run_until(c, lambda: len(conn.issued) >= 2)
    assert sleeps.waits[0] == 1.0 and "md-stream-sip-internal" in pages.fired_keys() and not conn.overlap


async def test_a_tape_that_cannot_take_an_event_never_stops_the_state() -> None:
    from tests.helpers import T0

    class BadSink:
        def record(
            self, stream: str, events: list[dict[str, Any]], recv: Any, size: int = 0, frame: Any = None
        ) -> None:
            raise TypeError("bytes in an event")

        def gap(self, stream: str, event: str, at: Any) -> None:
            pass

    s = MarketState(sink=BadSink(), now=lambda: T0)
    s.on_events("sip", [{"T": "q", "S": "A", "bp": 1, "ap": 2, "bs": 1, "as": 1, "t": "2026-11-30T15:00:00Z"}], T0)
    assert s.tape_errors == 1 and "A" in s.stock_quotes


async def test_release_drops_only_what_was_not_wanted_again_and_unsubscribes_it() -> None:
    codec = MsgpackCodec()
    sock = FakeSocket([CONNECTED, AUTHED], codec)
    ev, conn = Events(), ScriptedConnect([sock])
    c = opra_client(KEY, SECRET, ev, None, connect=conn, sleep=Sleeps())
    task = asyncio.create_task(c.run())
    await wait_until(lambda: bool(ev.up))
    a, b = "AAPL261218C00000100", "AAPL261218C00000200"
    await c.want("quotes", [a, b])
    mine = {s: t for s in (a, b) if (t := c.stamp("quotes", s)) is not None}
    await c.want("quotes", [b])  # wanted again since (an engine, say): kept
    assert await c.release("quotes", mine) == [a]
    assert c.desired()["quotes"] == [b] and c.stamp("quotes", a) is None
    assert {"action": "unsubscribe", "quotes": [a]} in sock.sent
    assert await c.release("quotes", mine) == []  # a second release changes nothing
    await c.stop()
    await asyncio.wait_for(task, 5)


async def test_status_counts_what_the_host_acknowledged_and_what_is_wanted_and_names_no_symbol() -> None:
    codec = MsgpackCodec()
    sock = FakeSocket([CONNECTED, AUTHED], codec)
    ev, conn = Events(), ScriptedConnect([sock])
    c = opra_client(KEY, SECRET, ev, None, connect=conn, sleep=Sleeps())
    task = asyncio.create_task(c.run())
    await wait_until(lambda: bool(ev.up))
    a, b = "AAA261218C00000100", "AAA261218C00000200"
    await c.want("quotes", [a, b])
    await c.want("trades", [a])
    assert c.status()["subscribed"] == {}  # nothing is counted as subscribed before the host says so
    assert c.status()["wanted"] == {"quotes": 2, "trades": 1}
    c._on_frame(msgpack.packb([{"T": "subscription", "quotes": [a, b], "trades": [a]}]))
    s = c.status()
    assert s["subscribed"] == {"quotes": 2, "trades": 1} and s["quotes_subscribed"] == 2
    await c.release("quotes", {a: c.stamp("quotes", a) or 0})
    assert c.status()["wanted"] == {"quotes": 1, "trades": 1}
    assert c.status()["subscribed"] == {"quotes": 2, "trades": 1}  # until the host acknowledges the change
    assert "AAA" not in json.dumps(c.status())
    await c._close()  # the socket drops: what the host acknowledged on it no longer holds
    assert c.status()["subscribed"] == {} and c.status()["wanted"] == {"quotes": 1, "trades": 1}
    await c.stop()
    await asyncio.wait_for(task, 5)
