"""One SIP stock stream and one OPRA option stream, each a single connection (Alpaca allows one per endpoint, per login).

The rules, each with a named test:

  * Exactly one connection per client, ever. A reconnect closes the old socket first; nothing opens a second.
  * A 406 ("connection limit exceeded") means another holder has the login's connection. The client pages, closes,
    and waits a long, doubling interval before a single new attempt. It never opens a parallel connection.
  * Reconnects use exponential backoff with jitter; a session that stayed up resets it.
  * Halts and LULD come from the `statuses` and `lulds` channels, subscribed to `*`. Coverage (and so any
    "not halted" answer) exists only between a subscription acknowledgement and the next disconnect.
  * The OPRA stream speaks msgpack only (412 otherwise), has no `*` for quotes (413), has no bars (410), and is
    capped at 1,000 quote symbols (405): subscriptions are demand-driven with a least-recently-wanted eviction.
  * The URL must be `/v2/sip` or `/v1beta1/opra`; any other feed (including IEX and indicative) is refused.
  * Credentials are sent in the auth message, never in the URL.
"""

from __future__ import annotations

import asyncio
import collections
import datetime as dt
import json
import random
import time
from collections.abc import Awaitable, Callable, Iterable, Mapping
from typing import Any, ClassVar, Final, Protocol

import msgpack
import msgpack.exceptions
import websockets.asyncio.client
import websockets.exceptions
from pydantic import SecretStr
from quantdesk_core.config import Environment, Host, base_url_for

from quantdesk_market_data.errors import StreamError
from quantdesk_market_data.feeds import OPTION_FEED, STOCK_FEED, require_stream_url
from quantdesk_market_data.pages import Pages, page, recovered

AUTH_TIMEOUT_S: Final = 10.0
OPRA_MAX_QUOTE_SYMBOLS: Final = 1000
SYMBOLS_PER_MESSAGE: Final = 200
STABLE_AFTER_S: Final = 30.0
BACKOFF_BASE_S: Final = 1.0
BACKOFF_CAP_S: Final = 60.0
LIMIT_BACKOFF_S: Final = 300.0
LIMIT_BACKOFF_CAP_S: Final = 1800.0
INCIDENT_CODES: Final = ("406", "402", "409", "405", "410", "412", "413", "internal")
MAX_FRAME: Final = 8 * 1024 * 1024
STOCK_CHANNELS: Final = ("trades", "quotes", "bars", "updatedBars", "dailyBars", "statuses", "lulds")
OPTION_CHANNELS: Final = ("trades", "quotes")


class Socket(Protocol):
    async def send(self, message: str | bytes) -> None: ...
    async def recv(self) -> str | bytes: ...
    async def close(self) -> None: ...


ConnectFn = Callable[[str, dict[str, str]], Awaitable[Socket]]


async def connect_websocket(url: str, headers: dict[str, str]) -> Socket:
    """The real connector. `proxy=True` (the library default) honours HTTPS_PROXY and NO_PROXY, which is how the
    container reaches the stream host through the egress proxy."""
    return await websockets.asyncio.client.connect(
        url, additional_headers=headers, max_size=MAX_FRAME, open_timeout=15, proxy=True
    )


class Handler(Protocol):
    def on_events(
        self,
        stream: str,
        events: list[dict[str, Any]],
        recv: dt.datetime,
        size: int = 0,
        frame: str | bytes | None = None,
    ) -> None: ...
    def on_up(self, stream: str) -> None: ...
    def on_down(self, stream: str, reason: str) -> None: ...
    def on_subscription(self, stream: str, doc: dict[str, Any]) -> None: ...
    def on_entitlement_lost(self, stream: str) -> None: ...


def _plain(v: Any) -> Any:
    """Msgpack may carry a time as its Timestamp extension (type -1) instead of an RFC 3339 string. Every consumer
    (the quote parser, the tape) reads strings, so a Timestamp becomes the string Alpaca's JSON uses, nanoseconds
    kept. Any other extension type becomes a marker string, and raw bytes hex: nothing but plain values moves on."""
    if isinstance(v, msgpack.Timestamp):
        base = dt.datetime.fromtimestamp(v.seconds, dt.UTC).strftime("%Y-%m-%dT%H:%M:%S")
        return f"{base}.{v.nanoseconds:09d}Z"
    if isinstance(v, msgpack.ExtType):
        return f"ext:{v.code}"
    if isinstance(v, dict):
        return {k: _plain(x) for k, x in v.items()}
    if isinstance(v, list):
        return [_plain(x) for x in v]
    if isinstance(v, bytes):
        return v.hex()
    return v


_SCALARS: Final = frozenset({str, int, float, bool, type(None)})
# The tail of every header of a 12-byte type -1 extension, the only timestamp form with 64-bit seconds: msgpack decodes
# it as a Timestamp whether it comes as ext 8 (c7 0c ff), ext 16 (c8 00 0c ff) or ext 32 (c9 00 00 00 0c ff); the
# 4- and 8-byte forms (fixext or ext) hold at most 2**34 - 1 seconds, and no other length is a timestamp. A match
# elsewhere in a frame (inside a string, say) only sends that frame down the slower converting path.
_TIMESTAMP96: Final = b"\x0c\xff"
_CONTROL: Final = ("error", "subscription", "success")  # a tuple: `in` compares, so an unhashable "T" is no error


class _StampText:
    """`_plain`'s string for a msgpack Timestamp, with the seconds part kept for the next call: events arrive in time
    order, so most share their second with the one before and only the nanoseconds are formatted. The cache is one
    tuple, replaced whole, so two threads sharing an instance never pair one second's text with another's."""

    def __init__(self) -> None:
        self._last: tuple[int, str] = (-1, "")

    def __call__(self, v: msgpack.Timestamp) -> str:
        sec, base = self._last
        if v.seconds != sec:
            base = dt.datetime.fromtimestamp(v.seconds, dt.UTC).strftime("%Y-%m-%dT%H:%M:%S")
            self._last = (v.seconds, base)
        return f"{base}.{v.nanoseconds:09d}Z"


def _ext_text(code: int, _data: bytes) -> str:
    """msgpack's `ext_hook`: an extension other than the timestamp becomes `_plain`'s marker string at decode."""
    return f"ext:{code}"


def plain_doc(doc: Mapping[str, Any]) -> Mapping[str, Any]:
    """An event from `MsgpackCodec.decode_raw` with `_plain`'s values: the same dict when every value is already a
    plain scalar (a JSON event always is), else a converted copy. The decoded event itself is never changed: the tape
    writer may be encoding it on its own thread."""
    if all(v.__class__ in _SCALARS for v in doc.values()):
        return doc
    return {k: _plain(v) for k, v in doc.items()}


def tape_default(stamp: Callable[[msgpack.Timestamp], str] | None = None) -> Callable[[Any], Any]:
    """The JSON encoder's `default` for tape lines: a value `decode_raw` leaves raw (a msgpack Timestamp, raw bytes)
    becomes `_plain`'s value, so the line has the bytes it had when the event was converted at decode; anything else
    is `str()`, as before. (An unknown extension is already a string at decode: `_ext_text`.)

    It never raises, so one value can never cost the writer a batch: a timestamp it cannot format (which `decode_raw`
    does not let through) becomes its `str()`."""
    text = stamp or _StampText()

    def default(o: Any) -> Any:
        if isinstance(o, msgpack.Timestamp):
            try:
                return text(o)
            except (ValueError, OverflowError, OSError):
                return str(o)
        if isinstance(o, bytes):
            return o.hex()
        return str(o)

    return default


def _plain_docs(out: Any, stamp: _StampText) -> list[dict[str, Any]]:
    """`_plain` over a decoded frame, the same values, without walking every value in Python: a stream event is a flat
    map of strings and numbers, so only a value of another type (the timestamp extension, a list, raw bytes) is
    converted, in place in the freshly decoded map, by `_plain` itself (a Timestamp by `stamp`, which gives the
    same string)."""
    if not isinstance(out, dict | list):  # not a frame of events: exactly the general path, errors included
        p = _plain(out)
        return [p] if isinstance(p, dict) else [m for m in p if isinstance(m, dict)]
    docs = [out] if isinstance(out, dict) else [m for m in out if isinstance(m, dict)]
    for d in docs:
        fix = [(k, v) for k, v in d.items() if v.__class__ not in _SCALARS]
        for k, v in fix:
            d[k] = stamp(v) if v.__class__ is msgpack.Timestamp else _plain(v)
    return docs


class JsonCodec:
    headers: ClassVar[dict[str, str]] = {"Content-Type": "application/json"}

    def encode(self, msg: dict[str, Any]) -> str:
        return json.dumps(msg)

    def decode(self, frame: str | bytes) -> list[dict[str, Any]]:
        out = json.loads(frame)
        return [out] if isinstance(out, dict) else [m for m in out if isinstance(m, dict)]

    decode_raw = decode  # a JSON event holds plain values only


class MsgpackCodec:
    """The option stream is msgpack only: error 412 otherwise."""

    headers: ClassVar[dict[str, str]] = {"Content-Type": "application/msgpack"}

    def __init__(self) -> None:
        self._stamp = _StampText()

    def encode(self, msg: dict[str, Any]) -> bytes:
        return bytes(msgpack.packb(msg))

    def decode(self, frame: str | bytes) -> list[dict[str, Any]]:
        raw = frame.encode() if isinstance(frame, str) else frame
        return _plain_docs(msgpack.unpackb(raw, raw=False), self._stamp)

    def decode_raw(self, frame: str | bytes) -> list[dict[str, Any]]:
        """The stream path's decode (`_on_frame`): the events as msgpack decodes them, with no pass over their values
        in Python. A timestamp stays a msgpack Timestamp and raw bytes stay bytes (an unknown extension is already its
        marker string): the tape encodes them as `decode` would have converted them (`tape_default`), and the state
        converts an event when it is read (`plain_doc`). A frame that is no map or list of events: exactly `decode`.

        Only msgpack's 96-bit timestamp can carry seconds that `_plain` cannot format (out of `datetime`'s range, or
        negative): the 32- and 64-bit forms hold at most 2**34 - 1 seconds (year 2514). A frame holding the 96-bit
        form's header tail (`_TIMESTAMP96`, in any ext container) anywhere goes through `decode`, so it is converted or raises there, on the loop, exactly
        as before (the stream reconnects); no raw value the tape or the state cannot convert is ever let through."""
        raw = frame.encode() if isinstance(frame, str) else frame
        if _TIMESTAMP96 in raw:  # a timestamp that may be out of range: exactly `decode` (it raises where that does)
            return self.decode(raw)
        out = msgpack.unpackb(raw, raw=False, ext_hook=_ext_text)
        if out.__class__ is list:
            return [m for m in out if m.__class__ is dict]
        if out.__class__ is dict:
            return [out]
        return _plain_docs(out, self._stamp)


class Backoff:
    """Exponential with full jitter on the upper half; `rng` and the clock are injected for tests."""

    def __init__(
        self, base: float = BACKOFF_BASE_S, cap: float = BACKOFF_CAP_S, rng: Callable[[], float] = random.random
    ) -> None:
        self.base, self.cap, self._rng = base, cap, rng

    def delay(self, attempt: int) -> float:
        top = min(self.cap, self.base * (2 ** max(0, attempt)))
        return float(top / 2 + self._rng() * top / 2)


class _Fatal(Exception):
    def __init__(self, reason: str, long_wait: bool) -> None:
        super().__init__(reason)
        self.reason, self.long_wait = reason, long_wait


class StreamClient:
    def __init__(
        self,
        *,
        name: str,
        url: str,
        key_id: SecretStr,
        secret_key: SecretStr,
        codec: JsonCodec | MsgpackCodec,
        handler: Handler,
        channels: tuple[str, ...],
        pages: Pages | None = None,
        connect: ConnectFn = connect_websocket,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        monotonic: Callable[[], float] = time.monotonic,
        now: Callable[[], dt.datetime] = lambda: dt.datetime.now(dt.UTC),
        backoff: Backoff | None = None,
        limit_backoff_s: float = LIMIT_BACKOFF_S,
        max_quote_symbols: int | None = None,
        always: dict[str, set[str]] | None = None,
    ) -> None:
        self.feed = require_stream_url(url)  # refuses iex, indicative, the test stream and any other host or path
        self.name, self.url, self.codec, self.channels = name, url, codec, channels
        self._key, self._secret = key_id, secret_key
        self._handler, self._pages = handler, pages
        self._connect, self._sleep, self._monotonic, self._now = connect, sleep, monotonic, now
        self._backoff = backoff or Backoff()
        self._limit_backoff_s = limit_backoff_s
        self._max_quotes = max_quote_symbols
        self._always = {c: set(s) for c, s in (always or {}).items()}
        # symbol -> the stamp of its latest want, oldest first (the cap evicts from the front)
        self._wanted: dict[str, collections.OrderedDict[str, int]] = {c: collections.OrderedDict() for c in channels}
        self._stamp = 0
        self._ws: Socket | None = None
        self._live = False  # authenticated and every wanted subscription sent
        self._stop = False
        self.state = "idle"
        self.connects = 0
        self.open_sockets = 0
        self.max_open_sockets = 0
        self.last_error: str | None = None
        self.last_message_at: dt.datetime | None = None
        self.subscribed: dict[str, list[str]] = {}

    # ---- what is wanted ----
    def desired(self) -> dict[str, list[str]]:
        out = {c: sorted(s) for c, s in self._always.items() if s}
        for c, syms in self._wanted.items():
            if syms:
                out[c] = sorted(set(out.get(c, [])) | set(syms))
        return out

    async def want(self, channel: str, symbols: Iterable[str]) -> list[str]:
        """Add symbols to a channel (and send the change when connected). Returns symbols evicted to stay under the
        symbol cap, which are unsubscribed. Touching a symbol again makes it the most recently wanted."""
        if channel not in self._wanted:
            raise ValueError(f"channel {channel} is not available on this stream")
        syms = (
            [s for s in symbols if s != "*"] if self._max_quotes is not None and channel == "quotes" else list(symbols)
        )
        book = self._wanted[channel]
        new = [s for s in syms if s not in book]
        self._stamp += 1
        for s in syms:
            book[s] = self._stamp
            book.move_to_end(s)
        evicted: list[str] = []
        if self._max_quotes is not None and channel == "quotes":
            while len(book) > self._max_quotes:
                old, _ = book.popitem(last=False)
                evicted.append(old)
        if self._live and self._ws is not None:
            if evicted:
                await self._send_chunks("unsubscribe", {channel: evicted})
            if new:
                await self._send_chunks("subscribe", {channel: [s for s in new if s not in evicted]})
        return evicted

    def stamp(self, channel: str, symbol: str) -> int | None:
        """The stamp of the symbol's latest want on the channel, or None when it is not wanted."""
        return self._wanted[channel].get(symbol)

    async def release(self, channel: str, stamps: Mapping[str, int]) -> list[str]:
        """Stop wanting each symbol whose latest want is still the one stamped: a symbol wanted again since (by an
        engine, say) is kept. Returns the symbols released, which are unsubscribed (never one always subscribed)."""
        book = self._wanted[channel]
        gone = [s for s, t in stamps.items() if book.get(s) == t]
        for s in gone:
            del book[s]
        off = [s for s in gone if s not in self._always.get(channel, set())]
        if off and self._live and self._ws is not None:
            await self._send_chunks("unsubscribe", {channel: off})
        return gone

    async def _send_chunks(self, action: str, by_channel: dict[str, list[str]]) -> None:
        assert self._ws is not None
        for channel, syms in by_channel.items():
            for i in range(0, len(syms), SYMBOLS_PER_MESSAGE):
                await self._ws.send(self.codec.encode({"action": action, channel: syms[i : i + SYMBOLS_PER_MESSAGE]}))

    # ---- the loop ----
    @property
    def stopped(self) -> bool:
        return self._stop

    async def stop(self) -> None:
        self._stop = True
        await self._close()

    async def _close(self) -> None:
        ws, self._ws, self._live = self._ws, None, False
        self.subscribed = {}  # a closed socket carries nothing; the next acknowledgement says what it carries again
        if ws is not None:
            try:
                await ws.close()
            except Exception:  # noqa: BLE001, S110 — closing a dead socket must not stop the loop
                pass
            finally:
                self.open_sockets -= 1

    async def run(self) -> None:
        attempt = 0
        limit_attempt = 0
        while not self._stop:
            started = self._monotonic()
            long_wait = False
            try:
                await self._session()
                reason = "STREAM_CLOSED"
            except _Fatal as f:
                reason, long_wait = f.reason, f.long_wait
            except asyncio.CancelledError:
                await self._close()
                raise
            except (
                OSError,
                websockets.exceptions.WebSocketException,
                msgpack.exceptions.UnpackException,
                TimeoutError,
                ValueError,
                StreamError,
            ) as e:
                reason = getattr(e, "codes", (e.__class__.__name__.upper(),))[0]
            except Exception as e:  # noqa: BLE001 — an unexpected failure is a reconnect, never a dead stream
                reason = f"STREAM_INTERNAL_{e.__class__.__name__.upper()}"[:32]
                page(self._pages, f"md-stream-{self.name}-internal", "STREAM_INTERNAL_ERROR", 4)
            await self._close()  # the old socket is closed before anything else can happen
            self._handler.on_down(self.name, str(reason))
            self.last_error = str(reason)
            if self.stopped:
                return
            if self._monotonic() - started >= STABLE_AFTER_S:
                attempt = limit_attempt = 0
            if long_wait:
                self.state = "blocked"
                wait = min(LIMIT_BACKOFF_CAP_S, self._limit_backoff_s * (2**limit_attempt))
                limit_attempt += 1
            else:
                self.state = "backoff"
                wait = self._backoff.delay(attempt)
                attempt += 1
            await self._sleep(wait)

    async def _recv(self) -> list[dict[str, Any]]:
        assert self._ws is not None
        frame = await asyncio.wait_for(self._ws.recv(), AUTH_TIMEOUT_S)
        return self.codec.decode(frame)

    async def _session(self) -> None:
        if self._ws is not None:
            await self._close()
        self.state = "connecting"
        ws = await self._connect(self.url, dict(self.codec.headers))
        self._ws = ws
        self.connects += 1
        self.open_sockets += 1
        self.max_open_sockets = max(self.max_open_sockets, self.open_sockets)
        self.state = "authenticating"
        self._check_errors(await self._recv(), expect="connected")
        await ws.send(
            self.codec.encode(
                {"action": "auth", "key": self._key.get_secret_value(), "secret": self._secret.get_secret_value()}
            )
        )
        self._check_errors(await self._recv(), expect="authenticated")
        self.state = "subscribing"
        want = self.desired()
        await self._send_chunks("subscribe", want)
        self._live = True
        self.state = "live"
        for c in INCIDENT_CODES:  # each incident that can clear by reconnecting is resolved, so the next one pages
            recovered(self._pages, f"md-stream-{self.name}-{c}", f"STREAM_{c}_CLEARED")
        self._handler.on_up(self.name)
        while not self._stop:
            try:
                frame = await ws.recv()
            except websockets.exceptions.ConnectionClosed:
                return
            self._on_frame(frame)

    def _check_errors(self, docs: list[dict[str, Any]], expect: str) -> None:
        ok = False
        for d in docs:
            if d.get("T") == "error":
                self._raise_for_error(d)
            if d.get("T") == "success" and d.get("msg") == expect:
                ok = True
        if not ok:
            raise StreamError("STREAM_UNEXPECTED_FRAME", f"expected {expect}")

    def _raise_for_error(self, d: dict[str, Any]) -> None:
        code = d.get("code")
        if code == 406:
            page(self._pages, f"md-stream-{self.name}-406", "STREAM_406_CONNECTION_LIMIT", 5)
            raise _Fatal("STREAM_406", True)  # another holder has the login's connection: wait, never a second one
        if code == 402:
            page(self._pages, f"md-stream-{self.name}-402", "STREAM_AUTH_FAILED", 5)
            raise _Fatal("STREAM_402", True)
        if code == 409:
            page(self._pages, f"md-stream-{self.name}-409", "STREAM_NOT_ENTITLED", 5)
            self._handler.on_entitlement_lost(self.name)
            raise _Fatal("STREAM_409", True)
        if code in (410, 412, 413):
            page(self._pages, f"md-stream-{self.name}-{code}", "STREAM_PROTOCOL_ERROR", 5)
            raise _Fatal(f"STREAM_{code}", True)
        raise _Fatal(f"STREAM_{code}", False)

    def _on_frame(self, frame: str | bytes) -> None:
        recv = self._now()
        docs = self.codec.decode_raw(frame)
        data = [d for d in docs if d.get("T") not in _CONTROL]
        if len(data) != len(docs):  # a control message (rare): handled in order, before the frame's events go on
            for d in docs:
                t = d.get("T")
                if t == "error":
                    if d.get("code") == 405:  # over the symbol limit: the subscriptions are unchanged, keep running
                        page(self._pages, f"md-stream-{self.name}-405", "STREAM_SYMBOL_LIMIT", 4)
                        continue
                    self._raise_for_error(d)  # reads the code only
                elif t == "subscription":
                    sub: dict[str, Any] = _plain(d)
                    self.subscribed = {k: list(v) for k, v in sub.items() if isinstance(v, list)}
                    self._handler.on_subscription(self.name, sub)
        if data:
            self.last_message_at = recv
            # the frame itself goes on only when its events are exactly `data` (no control message in it): the tape
            # keeps it as received and its encoder process decodes it again, off the loop's interpreter lock
            whole = frame if len(data) == len(docs) else None
            self._handler.on_events(self.name, data, recv, size=len(frame), frame=whole)

    def status(self) -> dict[str, Any]:
        return {
            "state": self.state,
            "connects": self.connects,
            "open_sockets": self.open_sockets,
            "last_error": self.last_error,
            "last_message_at": self.last_message_at.isoformat() if self.last_message_at else None,
            "quotes_subscribed": len(self.subscribed.get("quotes", [])),
            # counts only, never a symbol: what the host acknowledged on the socket that is open now (empty while
            # none is), and what the service wants
            "subscribed": {c: len(v) for c, v in sorted(self.subscribed.items()) if v},
            "wanted": {c: len(v) for c, v in sorted(self._wanted.items()) if v},
        }


def sip_client(
    key_id: SecretStr, secret_key: SecretStr, handler: Handler, pages: Pages | None = None, **kw: Any
) -> StreamClient:
    """The one SIP stock stream. `statuses` and `lulds` are always subscribed to `*` (halts for every symbol); trades
    and quotes are added on demand."""
    return StreamClient(
        name="sip",
        url=base_url_for(Environment.LIVE, Host.DATA_STREAM_SIP),
        key_id=key_id,
        secret_key=secret_key,
        codec=JsonCodec(),
        handler=handler,
        channels=STOCK_CHANNELS,
        pages=pages,
        always={"statuses": {"*"}, "lulds": {"*"}},
        **kw,
    )


def opra_client(
    key_id: SecretStr, secret_key: SecretStr, handler: Handler, pages: Pages | None = None, **kw: Any
) -> StreamClient:
    """The one OPRA option stream: msgpack, quotes and trades by symbol (never `*` for quotes), 1,000 quote symbols."""
    return StreamClient(
        name="opra",
        url=base_url_for(Environment.LIVE, Host.DATA_STREAM_OPRA),
        key_id=key_id,
        secret_key=secret_key,
        codec=MsgpackCodec(),
        handler=handler,
        channels=OPTION_CHANNELS,
        pages=pages,
        max_quote_symbols=OPRA_MAX_QUOTE_SYMBOLS - 50,
        **kw,
    )


__all__ = ["OPTION_FEED", "STOCK_FEED", "Backoff", "StreamClient", "opra_client", "sip_client"]
