"""The tape's encoder process: frames in, finished gzip parts out, off the service's interpreter lock.

Why a process. The service's event loop and the tape writer thread share one interpreter lock. JSON-encoding a row
(about 5 µs) holds it, and gzip at level 6 (about 3.7 µs) mostly does not, so at the open and the close the writer
thread got about half a core while the loop got the rest, fell behind, and rows were dropped at the memory bound
(`backlog`), while the loop stalled waiting for the lock. This process has its own interpreter: the loop keeps a
reference to each frame as it arrived on the wire, the writer thread sends a part's frames here over a pipe (the
thread waits in `read` without the lock), and this process decodes, encodes and compresses them exactly as the writer
thread did. The part bytes do not change: the same decode (`decode_raw` of the stream's codec), the same control-message
filter as `_on_frame`, the same `encode_lines`, the same `gzip.compress(level 6, mtime 0)`. `encode_part` is that one
function; the writer thread calls it itself whenever the process is not there (not started, died, timed out).

The protocol, on the process's stdin and stdout (little-endian), one request in flight at a time. The writer thread
sends a request as one buffer, in as few writes as the pipe takes (one, with `PIPE_BYTES`). Sent piece by piece (a
write and a poll for each of a frame's two pieces, as before), a part of 5,000 one-row frames made 20,000 calls, each
with Python work around it under the interpreter lock. At a busy open the event loop holds that lock most of the time,
so the writer's rate is set by that work a row and by the wait for each hand-off of the lock: it then fell with the
loop's load, not with the CPU left (`tests/bench/tape_capacity.py`; the post-mortem of 2026-12-18 in quantdesk-infra).

    request:  b"QDT1" u32 n_items u16 len(stream) stream, then per item: u8 kind, u64 recv_ns, u32 rows, u32 len, data
    response: b"QDT1" u8 status (0 ok, 1 error) u32 rows u32 len, then the gzip part (or, for an error, its text)

An item is a frame (`KIND_JSON`: a SIP text frame as UTF-8; `KIND_MSGPACK`: an OPRA binary frame) or lines the writer
thread already encoded (`KIND_LINES`: a gap row, an event without its frame), joined by newlines. `rows` is what the
parent counted for the item; the process checks it against its own decode and fails the request on a difference, so a
part never holds a different number of rows than the parent charged and counts.

The process holds one request at a time (one part of about `FLUSH_ROWS` rows), takes no lock and opens no file. It
lowers its own priority (`nice`), so in the container's CPU share the event loop's thread runs first, and it exits when
its stdin closes (the service stopped or died). It reads no secret and gets none: its environment is fixed
(`child_env`), nothing of the service's (never a `QD_*` variable), it runs `-I` (isolated) Python, and the package's
own folder is on its path.
"""

from __future__ import annotations

import contextlib
import fcntl
import gzip
import json
import logging
import os
import select
import struct
import subprocess
import sys
import time
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import IO, Any, Final

from quantdesk_market_data.streams import _CONTROL, JsonCodec, MsgpackCodec, tape_default

log = logging.getLogger("qd")
MAGIC: Final = b"QDT1"
KIND_JSON: Final = 0
KIND_MSGPACK: Final = 1
KIND_LINES: Final = 2
# The codec of each stream's frames (`sip_client` speaks JSON, `opra_client` msgpack; a test pins both). A stream not
# listed here is recorded from its decoded events, as before.
FRAME_KINDS: Final = {"sip": KIND_JSON, "opra": KIND_MSGPACK}
GZIP_LEVEL: Final = 6
WORKER_NICE: Final = 5
REPLY_TIMEOUT_S: Final = 30.0  # a part that takes longer: the process is killed and the writer thread encodes it
RETRY_AFTER_S: Final = 60.0  # after a failure the process is started again no sooner than this
KILL_WAIT_S: Final = 1.0  # after SIGKILL, all the killed processes together are waited for at most this long
POLL_SLICE_S: Final = 0.25  # a wait on the pipe looks at a deadline moved by `close()` (`cap_at`) at least this often
# The pipes' size where the kernel allows it (Linux `F_SETPIPE_SZ`, at most `/proc/sys/fs/pipe-max-size`, 1 MiB by
# default): a part's request (about 0.5 MiB for 5,000 option rows) then goes in one write, not 8 of 64 KiB.
PIPE_BYTES: Final = 1 << 20
CHILD_ENV: Final = {"LANG": "C.UTF-8"}  # the process's whole environment, plus PATH: nothing of the service's
_HEAD = struct.Struct("<4sIH")
_ITEM = struct.Struct("<BQII")
_REPLY = struct.Struct("<4sBII")

# what json.dumps(..., these options) calls, with `default` giving a value the option stream's decode leaves raw (a
# msgpack timestamp, raw bytes) the plain value it had when the loop converted it, and `str()` for anything else
_ENCODE = json.JSONEncoder(separators=(",", ":"), default=tape_default()).encode


def encode_lines(stream: str, recv_ns: int, events: Iterable[Any]) -> list[str]:
    """The tape lines for events received together: for each, exactly
    `json.dumps({"recv_ns": recv_ns, "stream": stream, "ev": event}, separators=(",", ":"), default=str)`, with the
    shared head encoded once."""
    head = '{"recv_ns":' + _ENCODE(recv_ns) + ',"stream":' + _ENCODE(stream) + ',"ev":'
    return [head + _ENCODE(e) + "}" for e in events]


@dataclass(frozen=True, slots=True)
class Frame:
    """A stream frame as it came off the wire, kept by the recorder instead of its decoded events."""

    kind: int
    data: str | bytes


class PartMismatchError(ValueError):
    """A frame decoded here to a different number of events than the loop counted."""


_JSON, _MSGPACK = JsonCodec(), MsgpackCodec()


def frame_events(frame: Frame) -> list[dict[str, Any]]:
    """The events `_on_frame` hands on for this frame: the codec's `decode_raw`, without control messages."""
    codec = _JSON if frame.kind == KIND_JSON else _MSGPACK
    return [d for d in codec.decode_raw(frame.data) if d.get("T") not in _CONTROL]


def part_text(stream: str, items: Iterable[tuple[int, Frame | tuple[Any, ...], int]], strict: bool = True) -> str:
    return "\n".join(part_lines(stream, items, strict)) + "\n"


def part_lines(
    stream: str, items: Iterable[tuple[int, Frame | tuple[Any, ...], int]], strict: bool = True
) -> list[str]:
    """The text of one part: every item's lines, in order, each ending in a newline. An item is (recv ns, a frame or
    the events, rows the caller counted). `strict` (the process): a frame that decodes to another count than the
    caller's raises. Not strict (the writer thread's own encoding, the last resort): the frame's own events are
    written, and a frame that cannot be decoded (the loop decoded it, so never) is left out; both are logged."""
    lines: list[str] = []
    for recv_ns, payload, rows in items:
        try:
            events = frame_events(payload) if isinstance(payload, Frame) else payload
        except Exception:
            if strict:
                raise
            log.error("tape frame not decodable", extra={"rows": rows})
            continue
        if len(events) != rows:
            if strict:
                raise PartMismatchError(f"{len(events)} events, {rows} counted")
            log.error("tape frame rows differ", extra={"rows": rows, "events": len(events)})
        lines += encode_lines(stream, recv_ns, events)
    return lines


def compress(text: str) -> bytes:
    return gzip.compress(text.encode("utf-8"), compresslevel=GZIP_LEVEL, mtime=0)


def encode_part(stream: str, items: Iterable[tuple[int, Frame | tuple[Any, ...], int]]) -> tuple[bytes, int]:
    """One part's gzip bytes and the rows they hold, on the calling thread (the writer thread when the process is not
    there). Never raises for a frame (`part_lines`, not strict): the caller counts rows it charged but that are not
    there as dropped."""
    lines = part_lines(stream, items, strict=False)
    return compress("\n".join(lines) + "\n"), len(lines)


# ---- the parent's side ----
def _request(stream: str, items: Sequence[tuple[int, Frame | tuple[Any, ...], int]]) -> list[bytes]:
    """The request's pieces. Events without a frame (a gap row) are encoded here, on the writer thread."""
    name = stream.encode("utf-8")
    out = [_HEAD.pack(MAGIC, len(items), len(name)), name]
    for recv_ns, payload, rows in items:
        if isinstance(payload, Frame):
            kind, data = payload.kind, payload.data
            raw = data.encode("utf-8") if isinstance(data, str) else data
        else:
            kind, raw = KIND_LINES, "\n".join(encode_lines(stream, recv_ns, payload)).encode("utf-8")
        out += [_ITEM.pack(kind, recv_ns, rows, len(raw)), raw]
    return out


class WorkerError(RuntimeError):
    pass


def _spawn_args() -> list[str]:
    """`python -I` with this package's folder on the path: in the image it is site-packages (already on it, so nothing
    is added and the standard library stays first); in a checkout (tests) it is `src`, which `-I` would leave out."""
    root = str(Path(__file__).resolve().parent.parent)
    boot = (
        "import sys\n"
        "if sys.argv[1] not in sys.path: sys.path.append(sys.argv[1])\n"
        "from quantdesk_market_data.tape_worker import main\n"
        "main()"
    )
    return [sys.executable, "-I", "-c", boot, root]


class EncoderProcess:
    """The parent's handle on the encoder process: started on first use, one request at a time (one caller at a time:
    the writer thread, or the pool thread it hands this process's part to and waits for before its next window), stopped and dropped on any failure. A failure raises `WorkerError`; the caller encodes that part
    itself, and the process is started again on a later part, no sooner than `RETRY_AFTER_S`."""

    def __init__(self, *, timeout_s: float = REPLY_TIMEOUT_S, retry_after_s: float = RETRY_AFTER_S) -> None:
        self._proc: subprocess.Popen[bytes] | None = None
        self._timeout = timeout_s
        self._retry_after = retry_after_s
        self._failed_at: float | None = None
        self.starts = 0
        self.failures = 0
        self.last_error: str | None = None
        self.cap_at: float | None = None  # set by `close()`: a part in flight gives up at this monotonic time

    @property
    def available(self) -> bool:
        """Running, or allowed to be started now. For the writer side only, which owns the pipes: a process that died
        is found by its next part (the pipe fails), counted, and stopped there."""
        if self._proc is not None:
            return True
        return self._failed_at is None or time.monotonic() - self._failed_at >= self._retry_after

    @property
    def down(self) -> bool:
        """Dead, or waiting out a failure: for `/health`, from any thread. Read-only: it never touches the pipes
        (`poll()` only reaps the exit status), so it cannot race a part the writer has in flight."""
        proc = self._proc
        if proc is not None:
            return proc.poll() is not None
        return not self.available

    @property
    def pid(self) -> int | None:
        return None if self._proc is None else self._proc.pid

    def _start(self) -> subprocess.Popen[bytes]:
        if self._proc is None:
            self._proc = subprocess.Popen(  # noqa: S603 — our own interpreter and module, no shell, no input
                _spawn_args(),
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=None,
                close_fds=True,
                env=child_env(),  # never the service's own environment: no `QD_*` name reaches it
            )
            for pipe in (self._proc.stdin, self._proc.stdout):
                grow_pipe(pipe)
            self.starts += 1
        return self._proc

    def encode(
        self,
        stream: str,
        items: Sequence[tuple[int, Frame | tuple[Any, ...], int]],
        rows: int,
        timeout_s: float | None = None,
    ) -> bytes:
        """The part's gzip bytes from the process, within `timeout_s` (at most its own reply timeout). Raises
        WorkerError (the process is then stopped)."""
        try:
            wait = self._timeout if timeout_s is None else min(self._timeout, timeout_s)
            if wait <= 0:
                raise WorkerError("no time left")
            deadline = time.monotonic() + wait

            def due() -> float:  # `close()` may move it closer while this part is in flight (`cap_at`)
                return deadline if self.cap_at is None else min(deadline, self.cap_at)

            proc = self._start()
            assert proc.stdin is not None and proc.stdout is not None
            _write_all(proc.stdin, [b"".join(_request(stream, items))], due)  # one buffer: see the module's docstring
            magic, status, got, n = _REPLY.unpack(_read_exact(proc.stdout, _REPLY.size, due))
            body = _read_exact(proc.stdout, n, due)
        except Exception as e:  # whatever went wrong, the caller encodes the part itself
            self._fail(f"{e.__class__.__name__}")
            raise WorkerError(self.last_error) from e
        if magic != MAGIC or status != 0 or got != rows:
            self._fail("bad reply" if magic != MAGIC else f"status {status}" if status else "row count")
            raise WorkerError(self.last_error)
        return body

    def _fail(self, why: str) -> None:
        self.failures += 1
        self.last_error = why
        self._failed_at = time.monotonic()
        self.stop(wait_s=0.0)

    def stop(self, wait_s: float = 2.0) -> None:
        """Close its stdin (it exits on EOF); kill it if it has not gone within `wait_s`."""
        stop_all([self], wait_s)

    def _release(self) -> subprocess.Popen[bytes] | None:
        """Forget the process and close its stdin (it exits on EOF); the caller waits for it (`stop_all`)."""
        proc, self._proc = self._proc, None
        if proc is not None:
            with contextlib.suppress(OSError):
                if proc.stdin is not None:
                    proc.stdin.close()
        return proc


def stop_all(encoders: Sequence[EncoderProcess], wait_s: float = 2.0) -> None:
    """Stop several encoder processes under one deadline: every stdin is closed first, then they are waited for until
    the shared deadline, then every one still there is killed, and only then are the killed ones waited for, together,
    for at most `KILL_WAIT_S`. Two wedged processes cost `wait_s + KILL_WAIT_S` once, not once each. Every process is
    reaped (no zombie) and its stdout closed, on every path."""
    procs = [p for p in (e._release() for e in encoders) if p is not None]
    deadline = time.monotonic() + wait_s
    for proc in procs:  # a graceful exit on EOF, all under the one deadline
        with contextlib.suppress(subprocess.TimeoutExpired):
            proc.wait(timeout=max(0.0, deadline - time.monotonic()))
    alive = [p for p in procs if p.poll() is None]
    for proc in alive:  # every kill first, then the waits: never kill, wait, kill, wait
        with contextlib.suppress(OSError):
            proc.kill()
    reaped_by = time.monotonic() + KILL_WAIT_S
    for proc in alive:
        with contextlib.suppress(subprocess.TimeoutExpired):
            proc.wait(timeout=max(0.0, reaped_by - time.monotonic()))
    for proc in procs:
        with contextlib.suppress(OSError):
            if proc.stdout is not None:
                proc.stdout.close()


def child_env() -> dict[str, str]:
    """The process's whole environment, fixed: nothing is copied from the service's (no secret, no `QD_*`). It runs our
    own interpreter by its absolute path, so it needs no more."""
    return {"PATH": os.defpath, **CHILD_ENV}


def _wait(fd: int, write: bool, due: Callable[[], float]) -> None:
    p = select.poll()  # not select(): it refuses a descriptor of 1024 or more
    p.register(fd, select.POLLOUT if write else select.POLLIN)
    while True:
        left = due() - time.monotonic()
        if left <= 0:
            raise WorkerError("timeout")
        if p.poll(min(left, POLL_SLICE_S) * 1000):
            return


def grow_pipe(f: IO[bytes] | None) -> None:
    """Make a pipe `PIPE_BYTES` long where the kernel allows it (Linux); elsewhere, or if refused, it stays as it is."""
    setsz = getattr(fcntl, "F_SETPIPE_SZ", None)
    if f is None or setsz is None:
        return
    with contextlib.suppress(OSError):
        fcntl.fcntl(f.fileno(), setsz, PIPE_BYTES)


def _write_all(f: IO[bytes], pieces: list[bytes], due: Callable[[], float]) -> None:
    """Write every piece before `due()`. A write is tried first and the pipe waited for only when it is full, so a
    piece the pipe has room for costs one system call (each one lets go of the interpreter lock)."""
    fd = f.fileno()
    os.set_blocking(fd, False)
    for piece in pieces:
        view = memoryview(piece)
        while view:
            if due() - time.monotonic() <= 0:
                raise WorkerError("timeout")
            try:
                n = os.write(fd, view)
            except BlockingIOError:
                _wait(fd, True, due)
                continue
            view = view[n:]


def _read_exact(f: IO[bytes], n: int, due: Callable[[], float]) -> bytes:
    fd = f.fileno()
    os.set_blocking(fd, False)
    out = bytearray()
    while len(out) < n:
        _wait(fd, False, due)
        try:
            chunk = os.read(fd, min(n - len(out), 1 << 20))
        except BlockingIOError:
            continue
        if not chunk:
            raise WorkerError("closed")
        out += chunk
    return bytes(out)


# ---- the process's side ----
def _read(f: IO[bytes], n: int) -> bytes | None:
    buf = f.read(n)
    if not buf:
        return None
    if len(buf) != n:
        raise EOFError
    return buf


def serve(inp: IO[bytes], out: IO[bytes]) -> None:
    """Answer requests until stdin closes."""
    while True:
        head = _read(inp, _HEAD.size)
        if head is None:
            return
        magic, n_items, name_len = _HEAD.unpack(head)
        if magic != MAGIC:
            raise SystemExit(2)
        stream = (_read(inp, name_len) or b"").decode("utf-8")
        items: list[tuple[int, Frame | tuple[Any, ...], int]] = []
        lines_items: list[tuple[int, str, int]] = []  # (position, text, rows) of already-encoded lines
        for i in range(n_items):
            item = _read(inp, _ITEM.size)
            if item is None:
                raise EOFError
            kind, recv_ns, rows, length = _ITEM.unpack(item)
            data = _read(inp, length) if length else b""
            raw = data or b""
            if kind == KIND_LINES:
                lines_items.append((i, raw.decode("utf-8"), rows))
                items.append((recv_ns, (), 0))
            else:
                items.append((recv_ns, Frame(kind, raw.decode("utf-8") if kind == KIND_JSON else raw), rows))
        total = sum(r for _, _, r in items) + sum(r for _, _, r in lines_items)
        try:
            body = compress(_text(stream, items, lines_items))
            reply, status = body, 0
        except Exception as e:  # noqa: BLE001 — one bad part fails its request, never the process
            reply, status = e.__class__.__name__.encode(), 1
        out.write(_REPLY.pack(MAGIC, status, total, len(reply)) + reply)
        out.flush()


def _text(
    stream: str, items: list[tuple[int, Frame | tuple[Any, ...], int]], lines_items: list[tuple[int, str, int]]
) -> str:
    """`part_text`, with the parent's already-encoded lines put back in their places."""
    if not lines_items:
        return part_text(stream, items)
    pre = {i: text for i, text, _ in lines_items}
    chunks: list[str] = []
    for i, item in enumerate(items):
        if i in pre:
            chunks.append(pre[i] + "\n")
        else:
            chunks.append(part_text(stream, [item]))
    return "".join(chunks)


def main() -> None:
    with contextlib.suppress(OSError):
        os.nice(WORKER_NICE)
    try:
        serve(sys.stdin.buffer, sys.stdout.buffer)
    except BaseException:  # noqa: BLE001 — the parent sees the closed pipe and encodes itself; nothing goes to stderr
        os._exit(1)
