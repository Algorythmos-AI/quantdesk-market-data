"""Event-loop CPU per option frame: the loop decodes a frame and keeps its events, with no Python call per event.

A timestamp in an option event stays the msgpack Timestamp the decode made; the tape writer encodes it as the string
the loop used to convert it to, and the state converts an event when it is read. The golden test pins the tape for a
fixed frame sequence to the bytes the recorder wrote before this change.
"""

from __future__ import annotations

import datetime as dt
import gzip
import hashlib
import json
import sys
from pathlib import Path
from types import FrameType
from typing import Any

import msgpack
import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

import quantdesk_market_data
from quantdesk_market_data import streams, tape, tape_worker
from quantdesk_market_data.state import MarketState
from quantdesk_market_data.streams import MsgpackCodec, _plain, opra_client, sip_client
from quantdesk_market_data.tape import TapeRecorder
from tests.helpers import KEY, SECRET

T = dt.datetime(2026, 11, 30, 15, 0, tzinfo=dt.UTC)  # Monday 10:00 New York
SESSION = "2026-11-30"
TS1 = msgpack.Timestamp.from_unix_nano(1_796_050_800_000_000_123)
TS2 = msgpack.Timestamp.from_unix_nano(1_796_050_801_000_000_456)
A, B = "ROOTA261218C00200000", "ROOTB261218P00100000"
OPRA_FRAMES: list[Any] = [
    [{"T": "q", "S": A, "t": TS1, "bx": "C", "bp": 1.25, "bs": 3, "ax": "C", "ap": 1.3, "as": 4, "c": "A"}],
    [
        {"T": "t", "S": A, "t": TS2, "p": 1.27, "s": 2, "x": "N", "c": "S"},
        {"T": "q", "S": B, "t": TS2, "bp": 0.5, "ap": 0.55, "bs": 1, "as": 9, "c": [TS1, b"\x01\x02"]},
        {
            "T": "x",
            "S": "ODD",
            "t": TS1,
            "n": {"a": TS2, "b": [msgpack.ExtType(5, b"zz"), None, True, 1.5]},
            "b": b"\xff",
        },
        {"T": "q", "S": 7, "t": TS1},
    ],
    {"T": "q", "S": A, "t": TS2, "bp": 1.26, "bs": 3, "ap": 1.31, "as": 4, "c": "A", "u": "é"},
    [{"T": "subscription", "quotes": [A], "trades": []}, {"T": "success", "msg": "x"}],
]
SIP_FRAMES: list[Any] = [
    [
        {
            "T": "q",
            "S": "SYMA",
            "bp": 10.0,
            "bs": 1,
            "ap": 10.01,
            "as": 2,
            "c": ["R"],
            "z": "C",
            "t": "2026-11-30T15:00:00Z",
        }
    ],
    [
        {
            "T": "t",
            "S": "SYMA",
            "i": 5,
            "x": "K",
            "p": 10.0,
            "s": 100,
            "c": ["@"],
            "z": "C",
            "t": "2026-11-30T15:00:00.5Z",
        },
        {
            "T": "s",
            "S": "SYMB",
            "sc": "H",
            "sm": "Halt",
            "rc": "T1",
            "rm": "news",
            "t": "2026-11-30T15:00:01Z",
            "z": "C",
        },
    ],
]
# computed on the recorder before this change (2f06c87). The gzip bytes depend on the zlib build (they differ between
# macOS and Linux), so what is pinned is platform-free: each part's name and decompressed lines, and the manifest without
# `sealed_at` and without each part's compressed sha256 and size (those are checked against the files by `verify`).
GOLDEN_LINES = "bb848609a2bdbf529bd0c0a694f21fac4ac1aa518ec5cd9f1a0bf96175ba35e9"
GOLDEN_MANIFEST = "1d196fd55a5484452ab320966f0b362b97fc8fdc0d9ad5cb9f4ec5681fc1e8db"


def replay(root: Path) -> MarketState:
    """The frames through the stream clients' own frame handler, with the tape writer running, then closed."""
    rec = TapeRecorder(root, free_bytes=lambda p: 10**12)
    rec.start_writer()
    state = MarketState(sink=rec, now=lambda: T)
    opra = opra_client(KEY, SECRET, state, now=lambda: T)
    sip = sip_client(KEY, SECRET, state, now=lambda: T)
    state.on_up("opra")
    for f in OPRA_FRAMES:
        opra._on_frame(bytes(msgpack.packb(f)))
    for f in SIP_FRAMES:
        sip._on_frame(json.dumps(f))
    state.on_down("opra", "STREAM_CLOSED")
    rec.close()
    return state


def tape_digests(root: Path) -> tuple[str, str]:
    """The sha256 of every part's path and decompressed bytes, and of the sealed manifest without its time and its
    compressed hashes and sizes (which `verify` checks against the files)."""
    h = hashlib.sha256()
    for p in sorted(root.rglob("*.jsonl.gz")):
        h.update(p.relative_to(root).as_posix().encode() + b"\0" + gzip.decompress(p.read_bytes()) + b"\0")
    doc = TapeRecorder(root).seal(SESSION)
    assert doc is not None
    assert tape.verify(root / SESSION) == []
    doc.pop("sealed_at")
    doc["parts"] = [{k: v for k, v in part.items() if k not in ("sha256", "bytes")} for part in doc["parts"]]
    return h.hexdigest(), hashlib.sha256(json.dumps(doc, sort_keys=True).encode()).hexdigest()


def test_the_tape_for_a_fixed_frame_sequence_is_byte_identical_to_before(tmp_path: Path) -> None:
    replay(tmp_path)
    assert [p.name for p in sorted((tmp_path / SESSION).glob("*.jsonl.gz"))] == [
        "opra-0001.jsonl.gz",
        "sip-0001.jsonl.gz",
    ]
    assert tape_digests(tmp_path) == (GOLDEN_LINES, GOLDEN_MANIFEST)
    lines = gzip.decompress((tmp_path / SESSION / "opra-0001.jsonl.gz").read_bytes()).decode().splitlines()
    assert [json.loads(x)["ev"]["T"] for x in lines] == ["gap", "q", "t", "q", "x", "q", "q", "gap"]  # in order, all


def test_option_quotes_and_trades_read_as_when_the_loop_converted_every_event(tmp_path: Path) -> None:
    got = replay(tmp_path)
    want = MarketState(now=lambda: T)
    codec = MsgpackCodec()
    for f in OPRA_FRAMES:  # the converting decode, as the loop did before
        docs = codec.decode(bytes(msgpack.packb(f)))
        want.on_events("opra", [d for d in docs if d.get("T") not in ("subscription", "success")], T)
    assert dict(got.option_quotes) == dict(want.option_quotes) and len(got.option_quotes) == 2
    assert dict(got.option_trades) == dict(want.option_trades) and len(got.option_trades) == 1
    q = got.option_quotes[B]
    assert q.ts == dt.datetime(2026, 11, 30, 15, 0, 1, tzinfo=dt.UTC) and q.conditions == (_plain(TS1), "0102")


def python_calls_into_the_service(fn: Any) -> int:
    """How many Python functions of this package `fn()` calls (builtins and other libraries are not counted)."""
    root = str(Path(quantdesk_market_data.__file__).parent)
    n = 0

    def prof(frame: FrameType, event: str, _arg: Any) -> None:
        nonlocal n
        if event == "call" and frame.f_code.co_filename.startswith(root):
            n += 1

    sys.setprofile(prof)
    try:
        fn()
    finally:
        sys.setprofile(None)
    return n


def test_an_option_frame_costs_the_loop_no_python_call_per_event(tmp_path: Path) -> None:
    rec = TapeRecorder(tmp_path, flush_rows=10**6, free_bytes=lambda p: 10**12)
    client = opra_client(KEY, SECRET, MarketState(sink=rec), now=lambda: T)

    def frame(n: int) -> bytes:
        evs = [
            {"T": "q" if i % 5 else "t", "S": f"ROOTA261218C{i:08d}", "t": TS1, "bp": 1.0, "ap": 1.1, "c": "A"}
            for i in range(n)
        ]
        return bytes(msgpack.packb(evs))

    client._on_frame(frame(1))  # the session key and the sealed check, once
    small, large = frame(10), frame(100)
    calls_small = python_calls_into_the_service(lambda: client._on_frame(small))
    calls_large = python_calls_into_the_service(lambda: client._on_frame(large))
    assert calls_large == calls_small  # before: a timestamp conversion, an `_apply` and a book `put` for every event


_mp_leaf = (
    st.none()
    | st.booleans()
    | st.integers(-(2**63), 2**64 - 1)
    | st.floats(allow_nan=False)
    | st.text(max_size=8)
    | st.binary(max_size=8)
    | st.builds(msgpack.Timestamp, st.integers(0, 2**34 - 1), st.integers(0, 999_999_999))
    | st.builds(msgpack.Timestamp, st.integers(-(2**63), 2**63 - 1), st.integers(0, 999_999_999))  # 96-bit form
    | st.builds(msgpack.ExtType, st.integers(0, 127), st.binary(max_size=4))
)
_mp = st.recursive(
    _mp_leaf,
    lambda kids: st.lists(kids, max_size=4) | st.dictionaries(st.text(max_size=4), kids, max_size=5),
    max_leaves=16,
)


@settings(max_examples=300, deadline=None)
@given(doc=_mp)
def test_a_raw_option_frame_gives_the_tape_lines_and_values_of_the_converted_one(doc: Any) -> None:
    for frame in as_every_ext_container(bytes(msgpack.packb(doc))):
        same_as_the_converting_decode(frame)


EXT8_TS96 = b"\xc7\x0c\xff"
EXT16_TS96 = b"\xc8\x00\x0c\xff"
EXT32_TS96 = b"\xc9\x00\x00\x00\x0c\xff"


def as_every_ext_container(frame: bytes) -> list[bytes]:
    """The frame as packed (a 96-bit timestamp in ext 8), and with each such header as ext 16 and as ext 32 (msgpack
    decodes all three as the same Timestamp). A match inside other bytes changes the frame for both decodes alike."""
    return [frame, frame.replace(EXT8_TS96, EXT16_TS96), frame.replace(EXT8_TS96, EXT32_TS96)]


def same_as_the_converting_decode(frame: bytes) -> None:
    codec = MsgpackCodec()
    try:
        want = codec.decode(frame)
    except Exception as e:  # noqa: BLE001 — no events, or a timestamp out of range: fails the same way, at decode
        with pytest.raises(type(e)):
            codec.decode_raw(frame)
        return
    raw = codec.decode_raw(frame)
    ns = 1_796_050_800_000_000_000
    old = [json.dumps({"recv_ns": ns, "stream": "opra", "ev": e}, separators=(",", ":"), default=str) for e in want]
    assert tape_worker.encode_lines("opra", ns, raw) == old
    assert [streams.plain_doc(d) for d in raw] == want


GOOD = [{"T": "q", "S": A, "t": TS1, "bp": 1.25, "bs": 3, "ap": 1.3, "as": 4, "c": "A"}]
OUT_OF_RANGE = msgpack.Timestamp(300_000_000_000, 0)  # year 11476: `datetime` cannot hold it


@pytest.mark.parametrize("header", [EXT8_TS96, EXT16_TS96, EXT32_TS96], ids=["ext8", "ext16", "ext32"])
def test_a_frame_with_an_out_of_range_timestamp_raises_at_decode_and_the_tape_keeps_every_earlier_row(
    tmp_path: Path, header: bytes
) -> None:
    rec = TapeRecorder(tmp_path, free_bytes=lambda p: 10**12)
    rec.start_writer()
    state = MarketState(sink=rec, now=lambda: T)
    sip, opra = sip_client(KEY, SECRET, state, now=lambda: T), opra_client(KEY, SECRET, state, now=lambda: T)
    sip._on_frame(json.dumps(SIP_FRAMES[0]))
    opra._on_frame(bytes(msgpack.packb(GOOD)))
    bad = [{"T": "q", "S": B, "t": OUT_OF_RANGE, "bp": 0.5, "ap": 0.55}]
    with pytest.raises(ValueError):  # as before: the frame raises on the loop and the stream reconnects
        opra._on_frame(bytes(msgpack.packb(bad)).replace(EXT8_TS96, header))
    rec.close()
    assert B not in state.option_quotes and state.option_quotes[A].bid == 1.25  # nothing unreadable reached the book
    assert rec.writer_errors == 0 and rec.rows_recorded == 2
    assert not (tmp_path / "dropped").exists()
    text = {
        s: gzip.decompress((tmp_path / SESSION / f"{s}-0001.jsonl.gz").read_bytes()).decode() for s in ("sip", "opra")
    }
    assert text["sip"].count("\n") == 1 and text["opra"].count("\n") == 1


def test_an_in_range_96_bit_timestamp_reads_and_records_as_before(tmp_path: Path) -> None:
    ts = msgpack.Timestamp(2**34, 7)  # past the 64-bit form: packed as 96-bit, still a year datetime holds
    frame = bytes(msgpack.packb([{"T": "q", "S": A, "t": ts, "bp": 1.0, "ap": 1.1, "bs": 1, "as": 1}]))
    assert b"\xc7\x0c\xff" in frame
    rec = TapeRecorder(tmp_path, free_bytes=lambda p: 10**12)
    state = MarketState(sink=rec, now=lambda: T)
    opra_client(KEY, SECRET, state, now=lambda: T)._on_frame(frame)
    rec.flush()
    assert state.option_quotes[A].ts == dt.datetime(2514, 5, 30, 1, 53, 4, tzinfo=dt.UTC)
    line = gzip.decompress(next(tmp_path.rglob("opra-*.jsonl.gz")).read_bytes()).decode()
    assert json.loads(line)["ev"]["t"] == _plain(ts) == "2514-05-30T01:53:04.000000007Z"


def test_the_tape_encoder_never_raises_on_a_value_it_cannot_format() -> None:
    default = streams.tape_default()
    assert default(OUT_OF_RANGE) == str(OUT_OF_RANGE) and default(b"\x00\xff") == "00ff" and default(1j) == "1j"


def test_a_subscription_message_reaches_the_client_with_plain_values() -> None:
    client = opra_client(KEY, SECRET, MarketState(now=lambda: T), now=lambda: T)
    client._on_frame(bytes(msgpack.packb([{"T": "subscription", "quotes": [A, b"\x01"], "trades": []}])))
    assert client.subscribed == {"quotes": [A, "01"], "trades": []}
