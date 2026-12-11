"""SIGTERM must reach the shutdown code. uvicorn raises the captured signal again once `serve()` returns, with the
default handler back, so without `serve_then_stop` the process died with 143 before `svc.stop` ran and every row the
tape buffered was lost uncounted. A real process, a real signal."""

from __future__ import annotations

import os
import signal
import subprocess
import sys
import time
from pathlib import Path

SCRIPT = r"""
import asyncio, json, sys, time
from pathlib import Path
import uvicorn
from quantdesk_market_data.__main__ import serve_then_stop

out = Path(sys.argv[1])

async def app(scope, receive, send):
    if scope["type"] == "lifespan":
        while True:
            msg = await receive()
            if msg["type"] == "lifespan.startup":
                (out / "ready").write_text("1")  # signal handlers are in place by now
                await send({"type": "lifespan.startup.complete"})
            elif msg["type"] == "lifespan.shutdown":
                await send({"type": "lifespan.shutdown.complete"})
                return

async def stop(by):
    await asyncio.sleep(0.3)  # a stop that takes a while: a second SIGTERM meanwhile must not cut it short
    (out / "stopped").write_text(json.dumps({"left": by - time.monotonic()}))

config = uvicorn.Config(app, host="127.0.0.1", port=0, log_config=None, lifespan="on")
sys.exit(asyncio.run(serve_then_stop(config, stop)))
"""


def test_sigterm_runs_the_shutdown_and_exits_cleanly(tmp_path: Path) -> None:
    proc = subprocess.Popen([sys.executable, "-c", SCRIPT, str(tmp_path)], env={**os.environ, "PYTHONPATH": "src"})
    try:
        deadline = time.monotonic() + 20.0
        while not (tmp_path / "ready").exists():
            assert proc.poll() is None and time.monotonic() < deadline
            time.sleep(0.05)
        proc.send_signal(signal.SIGTERM)
        time.sleep(0.15)
        proc.send_signal(signal.SIGTERM)  # docker sends one; a second must not kill it mid-stop either
        assert proc.wait(timeout=20.0) == 0  # not 143 (-15): the signal was not raised again
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait()
    stopped = tmp_path / "stopped"
    assert stopped.exists()  # the shutdown ran
    import json

    left = json.loads(stopped.read_text())["left"]
    assert 20.0 < left <= 27.0  # the budget runs from the first SIGTERM, not from when serve() returned
