"""Offline CPU benchmark of the stream path: what each stage costs per 1,000 stream events.

    python scripts/bench_stream_cpu.py [--events 200000] [--per-frame 10] [--json]

No network and no keys: the frames are built here, shaped like the SIP (JSON) and OPRA (msgpack, with the timestamp
extension) streams, with made-up symbols and numbers. Each stage runs the service's own code on the same frames:

  ws         the websocket library parsing the frames off the wire (`ws_deflate`: with permessage-deflate)
  decode     the stream codec's decode on the loop (`decode_raw` of `JsonCodec` / `MsgpackCodec`), per frame
  state      `MarketState` applying the events (latest quotes and trades, halt evidence), no tape
  record     the tape's work on the caller's thread (`TapeRecorder.record`), no flush
  frame      the whole per-frame path on the event loop: `StreamClient._on_frame` -> decode -> state -> tape record
  flush      the tape's flush per 1,000 rows (whatever encoding is left to it, gzip, write, fsync): the writer thread

Times are CPU seconds of this process (`time.process_time`), reported as milliseconds per 1,000 events, the best of
`--repeat` runs. `loop_ms` (ws + frame, no deflate) is what the event loop thread spends; `total_ms` adds the writer
thread's flush. asyncio's own per-frame scheduling is not included.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import random
import sys
import tempfile
import time
import tracemalloc
from collections.abc import Callable
from pathlib import Path
from typing import Any

import msgpack
from pydantic import SecretStr
from websockets.client import ClientProtocol
from websockets.extensions.permessage_deflate import PerMessageDeflate
from websockets.frames import OP_BINARY, OP_TEXT, Frame
from websockets.protocol import State
from websockets.uri import parse_uri

from quantdesk_market_data.state import MarketState
from quantdesk_market_data.streams import JsonCodec, MsgpackCodec, StreamClient, opra_client, sip_client
from quantdesk_market_data.tape import TapeRecorder

T0 = dt.datetime(2026, 11, 30, 15, 0, tzinfo=dt.UTC)  # a Monday, 10:00 New York
STOCKS = [f"SYM{c}" for c in "ABCDEFGHIJ"]
OPTIONS = [f"ROOT{c}261218{cp}{k:08d}" for c in "ABCDEFGHIJ" for cp in "CP" for k in range(100000, 120000, 1000)]


def _iso(ns: int) -> str:
    s, n = divmod(ns, 1_000_000_000)
    return dt.datetime.fromtimestamp(s, dt.UTC).strftime("%Y-%m-%dT%H:%M:%S") + f".{n:09d}Z"


def sip_events(n: int, rng: random.Random) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    base = int(T0.timestamp() * 1e9)
    for i in range(n):
        sym, t = rng.choice(STOCKS), _iso(base + i * 50_000)
        px = round(50 + rng.random() * 400, 2)
        if rng.random() < 0.7:
            out.append(
                {
                    "T": "q",
                    "S": sym,
                    "bx": "K",
                    "bp": px,
                    "bs": rng.randint(1, 9),
                    "ax": "Q",
                    "ap": round(px + 0.01, 2),
                    "as": rng.randint(1, 9),
                    "c": ["R"],
                    "z": "C",
                    "t": t,
                }
            )
        else:
            out.append(
                {"T": "t", "S": sym, "i": i, "x": "K", "p": px, "s": rng.randint(1, 500), "c": ["@"], "z": "C", "t": t}
            )
    return out


def opra_events(n: int, rng: random.Random) -> list[dict[str, Any]]:
    """Option events as msgpack carries them: `t` is the timestamp extension, not a string."""
    out: list[dict[str, Any]] = []
    base = int(T0.timestamp() * 1e9)
    for i in range(n):
        sym, ts = rng.choice(OPTIONS), msgpack.Timestamp.from_unix_nano(base + i * 20_000)
        px = round(0.05 + rng.random() * 20, 2)
        if rng.random() < 0.95:
            out.append(
                {
                    "T": "q",
                    "S": sym,
                    "t": ts,
                    "bx": "C",
                    "bp": px,
                    "bs": rng.randint(1, 99),
                    "ax": "C",
                    "ap": round(px + 0.05, 2),
                    "as": rng.randint(1, 99),
                    "c": "A",
                }
            )
        else:
            out.append({"T": "t", "S": sym, "t": ts, "p": px, "s": rng.randint(1, 20), "x": "N", "c": "S"})
    return out


def frames(events: list[dict[str, Any]], per: int, encode: Callable[[Any], str | bytes]) -> list[str | bytes]:
    return [encode(events[i : i + per]) for i in range(0, len(events), per)]


def sip_frames(n: int, per: int, seed: int = 1) -> list[str | bytes]:
    return frames(sip_events(n, random.Random(seed)), per, json.dumps)  # noqa: S311 — made-up data, not secrets


def opra_frames(n: int, per: int, seed: int = 2) -> list[str | bytes]:
    return frames(opra_events(n, random.Random(seed)), per, lambda x: bytes(msgpack.packb(x)))  # noqa: S311


def client(name: str, handler: Any) -> StreamClient:
    """The service's own stream client for `name`; no connection is opened (frames are fed to `_on_frame`)."""
    make = sip_client if name == "sip" else opra_client
    return make(SecretStr("x"), SecretStr("x"), handler, now=lambda: T0)


def ws_bytes(raw: list[str | bytes], deflate: bool) -> bytes:
    """The frames as the server puts them on the wire (unmasked), compressed per message when `deflate`."""
    ext = [PerMessageDeflate(False, False, 15, 15)] if deflate else []
    out = bytearray()
    for f in raw:
        frame = Frame(OP_TEXT, f.encode()) if isinstance(f, str) else Frame(OP_BINARY, f)
        out += frame.serialize(mask=False, extensions=ext)
    return bytes(out)


def ws_parse(wire: bytes, deflate: bool, chunk: int = 16384) -> int:
    """What the websocket library does with those bytes on the event loop: parse, unmask (none), inflate, and turn a
    text message into a str (the asyncio connection does that in `recv`)."""
    proto = ClientProtocol(parse_uri("wss://h/x"), state=State.OPEN, max_size=None)
    if deflate:
        proto.extensions = [PerMessageDeflate(False, False, 15, 15)]
    n = 0
    for i in range(0, len(wire), chunk):
        proto.receive_data(wire[i : i + chunk])
        for ev in proto.events_received():
            if isinstance(ev, Frame):
                _ = bytes(ev.data).decode() if ev.opcode is OP_TEXT else ev.data
                n += 1
    return n


def _cpu(fn: Callable[[], object], repeat: int) -> float:
    best = float("inf")
    for _ in range(repeat):
        t = time.process_time()
        fn()
        best = min(best, time.process_time() - t)
    return best


def recorder(root: Path) -> TapeRecorder:
    return TapeRecorder(root, flush_rows=10**9, free_bytes=lambda p: 10**12)


def measure(stream: str, raw: list[str | bytes], n: int, repeat: int, root: Path) -> dict[str, float]:
    codec = JsonCodec() if stream == "sip" else MsgpackCodec()
    batches = [codec.decode_raw(f) for f in raw]
    per_k = 1000.0 / n
    out: dict[str, float] = {}
    for deflate in (False, True):
        wire = ws_bytes(raw, deflate)
        key = "ws_deflate_ms" if deflate else "ws_ms"
        out[key] = _cpu(lambda w=wire, d=deflate: ws_parse(w, d), repeat) * 1000 * per_k  # type: ignore[misc]
    out["decode_ms"] = _cpu(lambda: [codec.decode_raw(f) for f in raw], repeat) * 1000 * per_k

    def state() -> None:
        s = MarketState()
        for b in batches:
            s.on_events(stream, b, T0)

    out["state_ms"] = _cpu(state, repeat) * 1000 * per_k
    recs: list[TapeRecorder] = []

    def record() -> None:
        r = recorder(root / f"rec-{len(recs)}")
        recs.append(r)
        for b in batches:
            r.record(stream, b, T0)

    out["record_ms"] = _cpu(record, repeat) * 1000 * per_k

    def frame() -> None:
        r = recorder(root / f"frame-{len(recs)}")
        recs.append(r)
        c = client(stream, MarketState(sink=r))
        for f in raw:
            c._on_frame(f)

    out["frame_ms"] = _cpu(frame, repeat) * 1000 * per_k
    last = recs[-1]
    # the flush of everything the last frame run buffered (n rows), once: a part is never rewritten
    out["flush_ms"] = _cpu(last.flush, 1) * 1000 * per_k
    out["loop_ms"] = out["ws_ms"] + out["frame_ms"]
    out["total_ms"] = out["loop_ms"] + out["flush_ms"]
    out["gz_bytes_per_row"] = sum(p.stat().st_size for p in last.root.rglob("*.jsonl.gz")) / n

    # memory a buffered row holds until the writer takes it (frames decoded and buffered while nothing flushes)
    tracemalloc.start()
    r = recorder(root / "mem")
    c = client(stream, MarketState(sink=r))
    base = tracemalloc.get_traced_memory()[0]
    for f in raw:
        c._on_frame(f)
    out["buffer_bytes_per_row"] = (tracemalloc.get_traced_memory()[0] - base) / n
    tracemalloc.stop()
    return out


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--events", type=int, default=200_000)
    ap.add_argument("--per-frame", type=int, default=10)
    ap.add_argument("--repeat", type=int, default=3)
    ap.add_argument("--json", action="store_true")
    a = ap.parse_args(argv)
    results: dict[str, dict[str, float]] = {}
    with tempfile.TemporaryDirectory() as d:
        for stream, build in (("sip", sip_frames), ("opra", opra_frames)):
            results[stream] = measure(stream, build(a.events, a.per_frame), a.events, a.repeat, Path(d))
    if a.json:
        print(json.dumps(results, indent=2))
        return 0
    cols = [
        "ws_ms",
        "ws_deflate_ms",
        "decode_ms",
        "state_ms",
        "record_ms",
        "frame_ms",
        "flush_ms",
        "loop_ms",
        "total_ms",
    ]
    print(f"CPU ms per 1,000 events ({a.events} events, {a.per_frame} per frame, best of {a.repeat})")
    print("stream  " + "  ".join(f"{c:>13}" for c in cols))
    for stream, r in results.items():
        print(f"{stream:<7} " + "  ".join(f"{r[c]:>13.2f}" for c in cols))
    for stream, r in results.items():
        print(
            f"{stream}: gzip bytes per row {r['gz_bytes_per_row']:.1f}; "
            f"bytes held per buffered row {r['buffer_bytes_per_row']:.0f}"
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
