"""Replay recorded tape rows through the service's own stream path at a fixed rate, and measure the tape and the loop.

    python scripts/replay_tape_peak.py <folder of tape parts> --rate 72000 --seconds 300 [--out /data/out] [--json]

No network and no keys. The rows of the tape parts in the folder (`sip-NNNN.jsonl.gz`, `opra-NNNN.jsonl.gz`) are put
back into wire frames: rows of one stream with the same `recv_ns` were received together, so they are one frame again;
SIP frames as compact JSON text, OPRA frames as msgpack with each `t` as msgpack's Timestamp extension, as the streams
send them. The frames, in receive order across both streams and repeated as often as needed, go through each stream
client's own `_on_frame` (decode, state, tape) on an asyncio loop at `--rate` rows a second, with the tape writer (and
its encoder process) running and the service's loop-lag monitor (`LoopLag`, one wake a second) measuring the loop.

Each frame is also put on the wire as the stream server would (unmasked, permessage-deflate without context takeover,
so the repeated frames inflate alike) and parsed back by the websocket library's own protocol on the loop, as the
asyncio connection's `recv` does. What it does not run: the TLS layer, the HTTP routes, the heartbeat and the probes. Run it in a container with the service's limits (`--cpus`, `--memory 1g`).

Every second it samples the tape's buffered bytes and rows, the drop counts and the CPU and memory of this process and
of the encoder process. After `--seconds` it stops feeding and reports how long the writer took to catch up.
"""

from __future__ import annotations

import argparse
import asyncio
import datetime as dt
import gzip
import heapq
import json
import os
import sys
import tempfile
import time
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
from quantdesk_market_data.tape import FLUSH_ROWS, TapeRecorder


def _stamp(v: Any) -> Any:
    """`2026-12-09T14:31:00.123456789Z` -> msgpack Timestamp (what the OPRA stream sends); anything else unchanged."""
    if not (isinstance(v, str) and v.endswith("Z") and "T" in v):
        return v
    base, _, frac = v[:-1].partition(".")
    try:
        sec = int(dt.datetime.fromisoformat(base).replace(tzinfo=dt.UTC).timestamp())
    except ValueError:
        return v
    return msgpack.Timestamp(sec, int((frac or "0").ljust(9, "0")[:9]))


def _wire_frame(stream: str, events: list[dict[str, Any]]) -> str | bytes:
    if stream == "sip":
        return json.dumps(events, separators=(",", ":"))
    return bytes(msgpack.packb([{k: (_stamp(v) if k == "t" else v) for k, v in e.items()} for e in events]))


def load_frames(folder: Path) -> list[tuple[str, str | bytes, int]]:
    """(stream, wire frame, rows), in receive order across the streams. Gap rows are left out."""
    per: dict[str, list[tuple[int, str | bytes, int]]] = {}
    for stream in ("sip", "opra"):
        out: list[tuple[int, str | bytes, int]] = []
        cur_ns: int | None = None
        evs: list[dict[str, Any]] = []
        for p in sorted(folder.glob(f"{stream}-*.jsonl.gz")):
            with gzip.open(p, "rt", encoding="utf-8") as f:
                for line in f:
                    row = json.loads(line)
                    if row["ev"].get("T") == "gap":
                        continue
                    if row["recv_ns"] != cur_ns:
                        if cur_ns is not None and evs:
                            out.append((cur_ns, _wire_frame(stream, evs), len(evs)))
                        cur_ns, evs = row["recv_ns"], []
                    evs.append(row["ev"])
        if cur_ns is not None and evs:
            out.append((cur_ns, _wire_frame(stream, evs), len(evs)))
        per[stream] = out
    merged = heapq.merge(*([(ns, s, f, n) for ns, f, n in fr] for s, fr in per.items()))
    return [(s, f, n) for _, s, f, n in merged]


def _deflate() -> PerMessageDeflate:
    return PerMessageDeflate(True, True, 15, 15)


def wire(frame: str | bytes) -> bytes:
    """The frame as the server sends it: one unmasked websocket frame, compressed."""
    f = Frame(OP_TEXT, frame.encode()) if isinstance(frame, str) else Frame(OP_BINARY, frame)
    return f.serialize(mask=False, extensions=[_deflate()])


def _proc(pid: int) -> tuple[float, int]:
    """CPU seconds (user + system) and resident bytes of a process, from /proc (Linux); (0, 0) elsewhere."""
    try:
        stat = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
        cpu = (int(stat[11]) + int(stat[12])) / os.sysconf("SC_CLK_TCK")
        rss = int(Path(f"/proc/{pid}/statm").read_text().split()[1]) * os.sysconf("SC_PAGE_SIZE")
        return cpu, rss
    except (OSError, IndexError, ValueError):
        return 0.0, 0


def saturation(samples: list[dict[str, Any]], step_s: float) -> list[dict[str, Any]]:
    """Per ramp step: the rate asked for, the rows actually fed a second, the backlog drops, how many rows the tape's
    buffer gained, and whether the step is saturated. It is saturated on any drop, when the rows waiting grew by more
    than 5 % of the rows fed in the step (two parts' worth of slack: the buffer is a sawtooth), or when the loop fed
    less than 95 % of the rate asked. Rows, not bytes: the old and new recorders charge a row differently."""
    out: list[dict[str, Any]] = []
    steps = sorted({x["step"] for x in samples})
    for k in steps:
        xs = [x for x in samples if x["step"] == k]
        if len(xs) < 2:
            continue
        a, b = xs[0], xs[-1]
        span = max(b["t"] - a["t"], 1e-9)
        fed = b["fed"] - a["fed"]
        grew = b["pending_rows"] - a["pending_rows"]
        drops = b["backlog_dropped"] - a["backlog_dropped"]
        fed_s = fed / span
        out.append(
            {
                "rate": a["rate"],
                "fed_rows_s": round(fed_s),
                "backlog_dropped": drops,
                "pending_grew_rows": grew,
                "buffer_mib_end": b["buffer_mib"],
                "lag_max_ms": max(x["lag_tick_max_ms"] for x in xs),
                "parent_cores": round((b["parent"][0] - a["parent"][0]) / span, 2),
                "encoder_cores": round((b["child"][0] - a["child"][0]) / span, 2),
                "saturated": drops > 0 or grew > max(2 * FLUSH_ROWS, 0.05 * fed) or fed_s < 0.95 * a["rate"],
            }
        )
    return out


async def run(
    frames: list[tuple[str, str | bytes, int]],
    rate: float,
    seconds: float,
    out: Path,
    ramp: tuple[float, float, float] | None = None,
    step_s: float = 30.0,
) -> dict[str, Any]:
    """Feed at `rate`, or, with `ramp` (start, stop, step), at start for `step_s`, then one step higher, up to stop."""
    rec = TapeRecorder(out, free_bytes=lambda p: 10**12)
    rec.start_writer()
    state = MarketState(sink=rec)
    key, secret = SecretStr("replay"), SecretStr("replay")
    clients = {"sip": sip_client(key, secret, state), "opra": opra_client(key, secret, state)}
    protos = {}
    for name in clients:
        proto = ClientProtocol(parse_uri("wss://h/x"), state=State.OPEN, max_size=None)
        proto.extensions = [_deflate()]
        protos[name] = proto
    wired = [(s, wire(f), n) for s, f, n in frames]
    lag = LoopLag()
    lag_task = asyncio.create_task(lag.run())
    samples: list[dict[str, Any]] = []
    sent = i = 0
    start = time.monotonic()
    next_sample = start + 1.0
    cpu0 = _proc(os.getpid())[0]
    if ramp is not None:
        seconds = step_s * (int((ramp[1] - ramp[0]) / ramp[2]) + 1)
    due = 0.0
    last = start
    saturated_steps = 0
    while (now := time.monotonic()) - start < seconds:
        step = int((now - start) / step_s) if ramp is not None else 0
        cur = ramp[0] + step * ramp[2] if ramp is not None else rate
        due += cur * (now - last)
        last = now
        while sent < due:
            stream, data, n = wired[i % len(wired)]
            proto = protos[stream]
            proto.receive_data(data)
            for ev in proto.events_received():
                if isinstance(ev, Frame):
                    clients[stream]._on_frame(bytes(ev.data).decode() if ev.opcode is OP_TEXT else bytes(ev.data))
            sent += n
            i += 1
        if now >= next_sample:
            kids = [_proc(e.pid) for e in getattr(rec, "_encoders", []) if e.pid]  # every encoder process, summed
            child = (sum(k[0] for k in kids), sum(k[1] for k in kids))
            samples.append(
                {
                    "t": round(now - start, 1),
                    "step": step,
                    "rate": cur,
                    "fed": sent,
                    "lag_tick_max_ms": lag.take_tick_max_ms(),
                    "buffer_mib": round(rec.buffer_bytes() / 2**20, 1),
                    "pending_rows": rec.pending_rows(),
                    "backlog_dropped": rec.backlog_dropped,
                    "rows_recorded": rec.rows_recorded,
                    "parent": _proc(os.getpid()),
                    "child": child,
                }
            )
            next_sample += 1.0
            if ramp is not None and (now - start) % step_s < 1.0 and step > 0:  # a step just ended: two saturated, stop
                done = saturation(samples, step_s)
                saturated_steps = sum(1 for x in done[-2:] if x["saturated"])
                if len(done) >= 2 and saturated_steps == 2:
                    break
        await asyncio.sleep(0.005)
    fed_s = time.monotonic() - start
    t0 = time.monotonic()
    while rec.pending_rows() > 2 * FLUSH_ROWS and time.monotonic() - t0 < 120:  # a part's worth per stream may wait
        await asyncio.sleep(0.05)
    catch_up_s = time.monotonic() - t0
    lag_task.cancel()
    child_cpu = sum(_proc(e.pid)[0] for e in getattr(rec, "_encoders", []) if e.pid)
    parent_cpu = _proc(os.getpid())[0] - cpu0
    await asyncio.to_thread(rec.close)
    bufs = [s["buffer_mib"] for s in samples]
    half = len(bufs) // 2
    return {
        "rate_rows_s": rate,
        "fed_s": round(fed_s, 1),
        "rows_fed": sent,
        "rows_recorded": rec.rows_recorded,
        "backlog_dropped": rec.backlog_dropped,
        "other_dropped": rec.write_dropped + rec.stop_dropped + rec.late_dropped + rec.disk_dropped,
        "encoder_failures": getattr(rec, "encoder_failures", None),
        "behind": rec.behind,
        "catch_up_s": round(catch_up_s, 1),
        "buffer_mib_max": max(bufs, default=0),
        "buffer_mib_mean_first_half": round(sum(bufs[:half]) / max(half, 1), 1),
        "buffer_mib_mean_second_half": round(sum(bufs[half:]) / max(len(bufs) - half, 1), 1),
        "loop_lag_p99_ms": lag.p99_ms(),
        "loop_lag_max_ms": round(lag.max_s * 1000),
        "loop_lag_over_500ms": lag.over,
        "loop_lag_samples": lag.samples,
        "parent_cpu_cores": round(parent_cpu / fed_s, 2),
        "encoder_cpu_cores": round(child_cpu / fed_s, 2),
        "parent_rss_mib_max": round(max((s["parent"][1] for s in samples), default=0) / 2**20),
        "encoder_rss_mib_max": round(max((s["child"][1] for s in samples), default=0) / 2**20),
        "steps": saturation(samples, step_s) if ramp is not None else [],
        "samples": samples,
    }


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("folder", type=Path)
    ap.add_argument("--rate", type=float, default=60_000.0)
    ap.add_argument("--seconds", type=float, default=300.0)
    ap.add_argument("--out", type=Path, default=None)
    ap.add_argument("--json", action="store_true")
    ap.add_argument("--ramp", default=None, help="START:STOP:STEP rows a second, one step every --step-seconds")
    ap.add_argument("--step-seconds", type=float, default=30.0)
    a = ap.parse_args()
    frames = load_frames(a.folder)
    rows = sum(n for _, _, n in frames)
    print(f"frames={len(frames)} rows={rows} rows_per_frame={rows / max(len(frames), 1):.1f}", file=sys.stderr)
    out = a.out or Path(tempfile.mkdtemp(prefix="tape-replay-"))
    ramp = tuple(float(x) for x in a.ramp.split(":")) if a.ramp else None
    res = asyncio.run(run(frames, a.rate, a.seconds, out, ramp=ramp, step_s=a.step_seconds))  # type: ignore[arg-type]
    if a.json:
        print(json.dumps(res))
    else:
        print(json.dumps({k: v for k, v in res.items() if k != "samples"}, indent=1))
    if ramp is not None:
        ok = [x["rate"] for x in res["steps"] if not x["saturated"]]
        bad = [x["rate"] for x in res["steps"] if x["saturated"]]
        print(
            f"ramp: highest unsaturated step {max(ok, default=0):.0f}, first saturated {min(bad, default=0):.0f}",
            file=sys.stderr,
        )


if __name__ == "__main__":
    main()
