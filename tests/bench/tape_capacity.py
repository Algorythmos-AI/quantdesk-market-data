"""The tape's capacity benchmark: a measured session's burst through the service's own stream path and the real recorder.

    python tests/bench/tape_capacity.py --profile 2026-12-16 [--opra-rows-per-frame 4] [--json]
    python tests/bench/tape_capacity.py --profile target --require-no-drops      # the capacity gate (exit 1 on a drop)
    python tests/bench/tape_capacity.py --profile 2026-12-16 --parts <folder of real tape parts>

No network, no keys, nothing shipped (it lives under `tests/`). On one asyncio loop, as in the service:

  wire     each frame is put on the wire as the stream server sends it (unmasked, permessage-deflate) and parsed back
           by the websocket library's own protocol, as the connection's `recv` does;
  stream   the stream client's own `_on_frame` (decode, control messages, `MarketState`, the tape's `record`);
  tape     the real `TapeRecorder` with its writer thread and encoder processes (`QD_MD_TAPE_ENCODERS`'s count),
           writing real parts (gzip, fsync, rename) to a temporary folder;
  loop     the service's `LoopLag` (one wake a second).

The input follows a rate profile, second by second, per stream (`PROFILES`): the measured sessions' bursts, and the
capacity target (`TARGET`). Frames are made here, shaped like the streams' (`opra_events`, `sip_events`: option and
stock quotes and trades with the fields Alpaca sends, prices walking per symbol so they compress like the real ones),
or, with `--parts`, rebuilt from real tape parts. Rows per frame follow a geometric distribution with the given mean
(the host's real figure is section C of the host read). Like a socket, the feed never waits for the loop: if the loop
falls behind, the frames due meanwhile are handled as fast as it can when it is back, as the kernel's buffer would.

Every second it samples the rows fed, written and buffered, the buffer's charge, the drops, the loop's lag and the CPU
of this process and of the encoder processes. Run it in a Linux container with the service's limits to compare with the
host (`--cpus 3.5 --memory 2g`); `run_capacity.sh` beside it does that, with other containers' load beside it.
"""

from __future__ import annotations

import argparse
import asyncio
import datetime as dt
import itertools
import json
import math
import os
import random
import sys
import tempfile
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import msgpack
from pydantic import SecretStr
from websockets.client import ClientProtocol
from websockets.extensions.permessage_deflate import PerMessageDeflate
from websockets.frames import OP_BINARY, OP_TEXT, Frame
from websockets.protocol import State
from websockets.uri import parse_uri

from quantdesk_market_data.looplag import LoopLag
from quantdesk_market_data.state import MarketState
from quantdesk_market_data.streams import opra_client, sip_client
from quantdesk_market_data.tape import ENCODERS, FLUSH_ROWS, TapeRecorder

# (seconds, OPRA rows a second, SIP rows a second). The bursts are what the tape itself recorded (rows by receive
# time; rows dropped are not in the tape, so each is a lower bound): 2026-12-16 OPRA 117,097 rows/s at its peak
# (14:33:50-14:34:00Z) and 4.6M rows in 50 s, SIP 1,100-3,550 rows/s; 2026-12-15 OPRA 52,502 rows/s at its peak.
PROFILES: dict[str, list[tuple[float, float, float]]] = {
    "2026-12-16": [
        (20, 15_000, 2_000),
        (10, 80_000, 3_500),
        (10, 117_000, 3_500),
        (30, 92_000, 3_000),
        (40, 15_000, 2_000),
    ],
    "2026-12-15": [(20, 15_000, 2_000), (90, 52_500, 3_000), (40, 15_000, 2_000)],
    # the capacity target (TARGET): twice 12-16's peak, held for twice its burst, then the same tail
    "target": [(20, 15_000, 2_000), (120, 234_000, 7_000), (40, 15_000, 2_000)],
}
TARGET: dict[str, Any] = {
    "profile": "target",
    "why": "2x the worst measured burst (12-16: 117k OPRA rows/s, a lower bound since its drops are not in the tape) for "
    "2x its length: one bad day's peak is not the worst day, the contracts recorded may grow, and the margin must "
    "survive the host's slower cores",
}
T0 = dt.datetime(2026, 12, 18, 14, 45, tzinfo=dt.UTC)
OPRA_EXCHANGES = "ABCDEHIJMNOPQSTUWXZ"
SIP_EXCHANGES = "ABCDHIJKLMNPQVWXYZ"


# ---- frames shaped like the streams' ----
@dataclass
class _Walk:
    price: float
    step: float

    def next(self, rng: random.Random) -> float:
        self.price = max(self.step, round(self.price + rng.choice((-1, 0, 0, 1)) * self.step, 2))
        return self.price


FED_SHARE_MIN = 0.99  # the share of the profile's rows the loop must feed for a run to count (a saturated loop fails)


def _contracts() -> list[str]:
    """400 contracts, as P2 holds: 10 roots x 2 expiries x 2 sides x 10 strikes (made-up roots and strikes)."""
    out = []
    for r in range(10):
        root = f"R{r:02d}"
        for exp in ("261218", "261224"):
            for side in "CP":
                for k in range(10):
                    out.append(f"{root}{exp}{side}{(100 + 5 * k) * 1000:08d}")
    return out


def opra_events(n: int, rng: random.Random, t0_ns: int) -> list[dict[str, Any]]:
    """Option events as the OPRA stream's msgpack carries them (`t` the timestamp extension): 95 % quotes."""
    syms = _contracts()
    walks = {s: _Walk(round(0.5 + rng.random() * 15, 2), 0.05) for s in syms}
    out: list[dict[str, Any]] = []
    for i in range(n):
        s = rng.choice(syms)
        ts = msgpack.Timestamp.from_unix_nano(t0_ns + i * 9_000 + rng.randrange(9_000))
        px = walks[s].next(rng)
        if rng.random() < 0.95:
            out.append(
                {
                    "T": "q",
                    "S": s,
                    "t": ts,
                    "bx": rng.choice(OPRA_EXCHANGES),
                    "bp": px,
                    "bs": int(rng.lognormvariate(3, 1.2)) + 1,
                    "ax": rng.choice(OPRA_EXCHANGES),
                    "ap": round(px + 0.05 * rng.randint(1, 4), 2),
                    "as": int(rng.lognormvariate(3, 1.2)) + 1,
                    "c": rng.choice("AAAAAB"),
                }
            )
        else:
            out.append(
                {
                    "T": "t",
                    "S": s,
                    "t": ts,
                    "p": px,
                    "s": rng.randint(1, 50),
                    "x": rng.choice(OPRA_EXCHANGES),
                    "c": rng.choice("SIa"),
                }
            )
    return out


def _iso(ns: int) -> str:
    s, frac = divmod(ns, 1_000_000_000)
    return dt.datetime.fromtimestamp(s, dt.UTC).strftime("%Y-%m-%dT%H:%M:%S") + f".{frac:09d}Z"


def sip_events(n: int, rng: random.Random, t0_ns: int) -> list[dict[str, Any]]:
    """Stock events as the SIP stream's JSON carries them: 80 % quotes, the rest trades."""
    syms = ["S" + chr(65 + i) * 2 for i in range(10)]
    walks = {s: _Walk(round(80 + rng.random() * 500, 2), 0.01) for s in syms}
    out: list[dict[str, Any]] = []
    for i in range(n):
        s = rng.choice(syms)
        t = _iso(t0_ns + i * 300_000 + rng.randrange(300_000))
        px = walks[s].next(rng)
        if rng.random() < 0.8:
            out.append(
                {
                    "T": "q",
                    "S": s,
                    "bx": rng.choice(SIP_EXCHANGES),
                    "bp": px,
                    "bs": rng.randint(1, 12),
                    "ax": rng.choice(SIP_EXCHANGES),
                    "ap": round(px + 0.01 * rng.randint(1, 3), 2),
                    "as": rng.randint(1, 12),
                    "c": ["R"],
                    "z": "B" if s < "SF" else "C",
                    "t": t,
                }
            )
        else:
            out.append(
                {
                    "T": "t",
                    "S": s,
                    "i": 10_000 + i,
                    "x": rng.choice(SIP_EXCHANGES),
                    "p": px,
                    "s": rng.randint(1, 400),
                    "c": ["@"],
                    "z": "C",
                    "t": t,
                }
            )
    return out


def group(events: list[dict[str, Any]], mean: float, rng: random.Random) -> list[list[dict[str, Any]]]:
    """Events cut into frames of a geometric number of rows with this mean (at least 1)."""
    p = 1.0 / max(1.0, mean)
    out, i = [], 0
    while i < len(events):
        k = 1 if p >= 1 else 1 + int(math.log(1 - rng.random()) / math.log(1 - p))
        out.append(events[i : i + k])
        i += k
    return out


def _deflate() -> PerMessageDeflate:
    return PerMessageDeflate(True, True, 15, 15)  # no context takeover: the same frame inflates alike every time


def wire(frame: str | bytes) -> bytes:
    f = Frame(OP_TEXT, frame.encode()) if isinstance(frame, str) else Frame(OP_BINARY, frame)
    return f.serialize(mask=False, extensions=[_deflate()])


def build_frames(
    opra_rows: int, sip_rows: int, opra_per_frame: float, sip_per_frame: float, seed: int = 7
) -> dict[str, list[tuple[bytes, int]]]:
    """(wire bytes, rows) per stream: a pool the feed cycles through (large enough that no part repeats itself)."""
    rng = random.Random(seed)  # made-up data
    t0 = int(T0.timestamp() * 1e9)
    opra = [
        (wire(bytes(msgpack.packb(f))), len(f)) for f in group(opra_events(opra_rows, rng, t0), opra_per_frame, rng)
    ]
    sip = [
        (wire(json.dumps(f, separators=(",", ":"))), len(f))
        for f in group(sip_events(sip_rows, rng, t0), sip_per_frame, rng)
    ]
    return {"opra": opra, "sip": sip}


def frames_from_parts(folder: Path) -> dict[str, list[tuple[bytes, int]]]:
    """(wire bytes, rows) per stream, rebuilt from real tape parts (rows received together are one frame again)."""
    from replay_tape_peak import load_frames  # scripts/, on pytest's path and this script's

    out: dict[str, list[tuple[bytes, int]]] = {"opra": [], "sip": []}
    for stream, frame, n in load_frames(folder):
        out[stream].append((wire(frame), n))
    return out


# ---- the run ----
def _proc(pid: int) -> tuple[float, int]:
    """CPU seconds and resident bytes of a process, from /proc (Linux); (0, 0) elsewhere."""
    try:
        stat = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
        cpu = (int(stat[11]) + int(stat[12])) / os.sysconf("SC_CLK_TCK")
        rss = int(Path(f"/proc/{pid}/statm").read_text().split()[1]) * os.sysconf("SC_PAGE_SIZE")
        return cpu, rss
    except (OSError, IndexError, ValueError):
        return 0.0, 0


def _rates(profile: list[tuple[float, float, float]], t: float) -> tuple[float, float]:
    for secs, opra, sip in profile:
        if t < secs:
            return opra, sip
        t -= secs
    return 0.0, 0.0


async def run(
    profile: list[tuple[float, float, float]],
    pool: dict[str, list[tuple[bytes, int]]],
    out: Path,
    encoders: int = ENCODERS,
    recorder: Callable[[Path, int], TapeRecorder] | None = None,
    sample: Callable[[TapeRecorder], dict[str, Any]] | None = None,
) -> dict[str, Any]:
    rec = recorder(out, encoders) if recorder else TapeRecorder(out, free_bytes=lambda p: 10**12, encoders=encoders)
    rec.start_writer()
    state = MarketState(sink=rec)
    key = SecretStr("bench")
    clients = {"sip": sip_client(key, key, state), "opra": opra_client(key, key, state)}
    protos: dict[str, ClientProtocol] = {}
    for name in clients:
        proto = ClientProtocol(parse_uri("wss://h/x"), state=State.OPEN, max_size=None)
        proto.extensions = [_deflate()]
        protos[name] = proto
    lag = LoopLag()
    lag_task = asyncio.create_task(lag.run())
    total_s = sum(p[0] for p in profile)
    fed = {"opra": 0, "sip": 0}
    due = {"opra": 0.0, "sip": 0.0}
    idx = {"opra": 0, "sip": 0}
    samples: list[dict[str, Any]] = []
    start = last = time.monotonic()
    next_sample = start + 1.0
    cpu0 = _proc(os.getpid())[0]
    while (now := time.monotonic()) - start < total_s:
        ro, rs = _rates(profile, now - start)
        due["opra"] += ro * (now - last)
        due["sip"] += rs * (now - last)
        last = now
        for stream in ("opra", "sip"):
            frames = pool[stream]
            proto, client = protos[stream], clients[stream]
            while fed[stream] < due[stream] and frames:
                data, n = frames[idx[stream] % len(frames)]
                idx[stream] += 1
                proto.receive_data(data)
                for ev in proto.events_received():
                    if isinstance(ev, Frame):
                        client._on_frame(bytes(ev.data).decode() if ev.opcode is OP_TEXT else bytes(ev.data))
                fed[stream] += n
                if time.monotonic() - now > 0.05:  # give the loop back as a socket read would; the rest is still due
                    break
        if now >= next_sample:
            kids = [_proc(e.pid) for e in getattr(rec, "_encoders", []) if e.pid]
            samples.append(
                {
                    "t": round(now - start, 1),
                    "opra_rate": ro,
                    "sip_rate": rs,
                    "fed": fed["opra"] + fed["sip"],
                    "recorded": rec.rows_recorded,
                    "pending": rec.pending_rows(),
                    "held": rec.held_rows(),
                    "buffer_mib": round(rec.buffer_bytes() / 2**20, 1),
                    "backlog_dropped": rec.backlog_dropped,
                    "lag_tick_max_ms": lag.take_tick_max_ms(),
                    "parent": _proc(os.getpid()),
                    "encoders": (sum(k[0] for k in kids), sum(k[1] for k in kids)),
                    **(sample(rec) if sample else {}),
                }
            )
            next_sample += 1.0
        await asyncio.sleep(0)
    fed_s = time.monotonic() - start
    t0 = time.monotonic()
    while (rec.pending_rows() > 2 * FLUSH_ROWS or rec.held_rows()) and time.monotonic() - t0 < 300:  # a part may wait
        await asyncio.sleep(0.05)
    catch_up_s = time.monotonic() - t0
    lag_task.cancel()
    enc_cpu = sum(_proc(e.pid)[0] for e in getattr(rec, "_encoders", []) if e.pid)
    parent_cpu = _proc(os.getpid())[0] - cpu0
    await asyncio.to_thread(rec.close)
    parts = sorted(out.glob("*/*.jsonl.gz"))
    disk = sum(p.stat().st_size for p in parts)
    rows_fed = fed["opra"] + fed["sip"]
    drain = [(b["recorded"] - a["recorded"]) / max(b["t"] - a["t"], 1e-9) for a, b in itertools.pairwise(samples)]
    return {
        "seconds": round(fed_s, 1),
        "rows_fed": rows_fed,
        "rows_recorded": rec.rows_recorded,
        "backlog_dropped": rec.backlog_dropped,
        "other_dropped": rec.write_dropped + rec.stop_dropped + rec.late_dropped + rec.disk_dropped,
        "encoder_failures": rec.encoder_failures,
        "lost_unaccounted": rows_fed
        - rec.rows_recorded
        - rec.backlog_dropped
        - rec.write_dropped
        - rec.stop_dropped
        - rec.late_dropped
        - rec.disk_dropped,
        "drain_rows_s_max": round(max(drain, default=0)),
        "buffer_mib_max": max((s["buffer_mib"] for s in samples), default=0),
        "pending_rows_max": max((s["pending"] for s in samples), default=0),
        "catch_up_s": round(catch_up_s, 1),
        "loop_lag_max_ms": round(lag.max_s * 1000),
        "loop_lag_p99_ms": lag.p99_ms(),
        "parent_cores": round(parent_cpu / fed_s, 2),
        "encoder_cores": round(enc_cpu / fed_s, 2),
        "parent_rss_mib_max": round(max((s["parent"][1] for s in samples), default=0) / 2**20),
        "bytes_per_row": round(disk / max(rec.rows_recorded, 1), 1),
        "parts": len(parts),
        "samples": samples,
    }


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--profile", default="2026-12-16", choices=sorted(PROFILES))
    ap.add_argument("--scale", type=float, default=1.0, help="multiply every rate (a ramp: run several)")
    ap.add_argument("--opra-rows-per-frame", type=float, default=4.0)
    ap.add_argument("--sip-rows-per-frame", type=float, default=2.0)
    ap.add_argument("--encoders", type=int, default=int(os.environ.get("QD_MD_TAPE_ENCODERS", ENCODERS)))
    ap.add_argument("--parts", type=Path, default=None, help="real tape parts to rebuild the frames from")
    ap.add_argument("--out", type=Path, default=None)
    ap.add_argument("--json", action="store_true", help="the whole result, samples included, as one JSON line")
    ap.add_argument(
        "--require-no-drops",
        action="store_true",
        help=f"exit 1 on any dropped or lost row, or when the loop fed less than {FED_SHARE_MIN:.0%} of the burst",
    )
    a = ap.parse_args()
    profile = [(s, o * a.scale, p * a.scale) for s, o, p in PROFILES[a.profile]]
    t = time.monotonic()
    pool = (
        frames_from_parts(a.parts)
        if a.parts
        else build_frames(600_000, 60_000, a.opra_rows_per_frame, a.sip_rows_per_frame)
    )
    print(
        f"frames built in {time.monotonic() - t:.0f}s: opra {len(pool['opra'])} sip {len(pool['sip'])}", file=sys.stderr
    )
    out = a.out or Path(tempfile.mkdtemp(prefix="tape-capacity-"))
    res = asyncio.run(run(profile, pool, out, encoders=a.encoders))
    asked = round(sum(secs * (o + q) for secs, o, q in profile))
    res |= {
        "rows_asked": asked,
        "fed_share": round(res["rows_fed"] / max(asked, 1), 3),  # under FED_SHARE_MIN: the loop could not keep up
        "profile": a.profile,
        "scale": a.scale,
        "encoders": a.encoders,
        "opra_rows_per_frame": a.opra_rows_per_frame,
    }
    if a.json:
        print(json.dumps(res))
    else:
        print(json.dumps({k: v for k, v in res.items() if k != "samples"}, indent=1))
        for s in res["samples"]:
            print(
                f"t={s['t']:6.1f} in={s['opra_rate'] + s['sip_rate']:8.0f} fed={s['fed']:9d} rec={s['recorded']:9d}"
                f" pend={s['pending']:8d} held={s['held']:7d} buf={s['buffer_mib']:6.1f}MiB drop={s['backlog_dropped']:8d}"
                f" lag={s['lag_tick_max_ms']:5d}ms",
                file=sys.stderr,
            )
    # a loop that could not even read the burst is a capacity failure too, never a pass with fewer rows
    bad = res["backlog_dropped"] or res["other_dropped"] or res["lost_unaccounted"] or res["fed_share"] < FED_SHARE_MIN
    if bad and a.require_no_drops:
        print(
            f"capacity gate: FAIL (dropped or lost rows, or fed {res['fed_share']:.1%} of the burst)", file=sys.stderr
        )
    return 1 if a.require_no_drops and bad else 0


if __name__ == "__main__":
    sys.exit(main())
