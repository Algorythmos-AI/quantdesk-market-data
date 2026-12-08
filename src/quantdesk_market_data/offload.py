"""Work that must not run on the event loop: the loop also carries both streams, so a large JSON body parsed or a file
synced on it delays every stream message behind it (P2 loop lag)."""

from __future__ import annotations

import asyncio
import json
import os
import threading
from pathlib import Path
from typing import Any, Final

import httpx

LARGE_BODY_BYTES: Final = 64 * 1024  # below this, parsing costs less than the hand-off to a thread

_append_lock = threading.Lock()  # appends from the worker threads land one at a time, as they did on the loop


async def json_of(r: httpx.Response) -> Any:
    """`r.json()`, on a worker thread when the body is large. Raises what `r.json()` raises."""
    if len(r.content) >= LARGE_BODY_BYTES:
        return await asyncio.to_thread(r.json)
    return r.json()


def _append_synced(path: Path, line: str) -> None:
    with _append_lock:
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("a", encoding="utf-8") as f:
            f.write(line)
            f.flush()
            os.fsync(f.fileno())


async def append_synced(path: Path, line: str) -> None:
    """Append `line` to `path` and fsync it, on a worker thread; returns once it is on disk. Raises an OSError."""
    await asyncio.to_thread(_append_synced, path, line)


def _read_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


async def read_json(path: Path) -> Any:
    """A JSON file's content, read and parsed on a worker thread. Raises an OSError or a ValueError."""
    return await asyncio.to_thread(_read_json, path)
