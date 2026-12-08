"""One writer at a time in the tape root: the prune (`prune --delete`) and the archive job each hold this lock for
their whole run, so a session folder never leaves the root while the other is reading it, and two prunes never
overlap. The lock is an exclusive, non-blocking `flock` on `<tape root>/tape.lock`; a run that finds it held does
nothing and says so (`TAPE_LOCKED`). The file is never deleted, and the kernel drops the lock when the holder exits.
The service's recorder does not take it: it only ever writes the open session, which neither job touches."""

from __future__ import annotations

import contextlib
import fcntl
import os
from collections.abc import Iterator
from pathlib import Path
from typing import Final

from quantdesk_market_data.errors import TapeLocked

LOCK_NAME: Final = "tape.lock"


@contextlib.contextmanager
def tape_lock(root: Path) -> Iterator[None]:
    """Hold the tape root's lock, or raise TapeLocked at once. A lock file that is a symlink is refused."""
    try:
        fd = os.open(root / LOCK_NAME, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    except OSError:
        raise TapeLocked("TAPE_LOCK_UNAVAILABLE", "the tape lock file cannot be opened") from None
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            raise TapeLocked("TAPE_LOCKED", "another prune or archive run holds the tape lock") from None
        yield
    finally:
        os.close(fd)  # closing the descriptor releases the lock
