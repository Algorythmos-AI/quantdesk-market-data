"""One writer at a time in the tape root: the prune (`prune --delete`) and the archive job each hold this lock for
their whole run, so a session folder never leaves the root while the other is reading it, and two prunes never
overlap. The lock is an exclusive, non-blocking `flock` on `<tape root>/tape.lock`; a run that finds it held does
nothing and says so (`TAPE_LOCKED`). The file is never deleted, and the kernel drops the lock when the holder exits.
The service's recorder does not take it: it only ever writes the open session, which neither job touches.

The lock file is opened read-only (`flock` needs no write access) and created with mode 0644 whatever the umask.
So a run by one user (a prune by hand as root, say) never leaves a file the archive job's user cannot lock, and no
user is given write access to anything. The file's owner is never changed."""

from __future__ import annotations

import contextlib
import errno
import fcntl
import os
from collections.abc import Iterator
from pathlib import Path
from typing import Final

from quantdesk_market_data.errors import TapeLocked

LOCK_NAME: Final = "tape.lock"
LOCK_MODE: Final = 0o644
_HELD: Final = (errno.EWOULDBLOCK, errno.EAGAIN)


def _open(path: Path) -> int:
    try:
        return os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    except FileNotFoundError:
        fd = os.open(path, os.O_RDONLY | os.O_CREAT | os.O_NOFOLLOW, LOCK_MODE)
        with contextlib.suppress(OSError):  # the umask may have narrowed it; only the file's owner can widen it
            os.fchmod(fd, LOCK_MODE)
        return fd


@contextlib.contextmanager
def tape_lock(root: Path) -> Iterator[None]:
    """Hold the tape root's lock, or raise TapeLocked at once: `TAPE_LOCKED` when another run holds it,
    `TAPE_LOCK_UNAVAILABLE` when the file cannot be opened (a symlink is refused; `read_only` is set when the reason
    is a read-only file system), `TAPE_LOCK_FAILED` for any other lock error."""
    try:
        fd = _open(root / LOCK_NAME)
    except OSError as e:
        err = TapeLocked("TAPE_LOCK_UNAVAILABLE", "the tape lock file cannot be opened")
        err.read_only = e.errno == errno.EROFS
        raise err from None
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as e:
            if e.errno in _HELD:
                raise TapeLocked("TAPE_LOCKED", "another prune or archive run holds the tape lock") from None
            raise TapeLocked("TAPE_LOCK_FAILED", "the tape lock could not be taken") from None
        yield
    finally:
        os.close(fd)  # closing the descriptor releases the lock
