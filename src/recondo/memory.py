"""A root on tmpfs, where the same layout is memory shared between processes."""

from __future__ import annotations

import logging
import os
import re
import shutil
import stat
import tempfile
from pathlib import Path

logger = logging.getLogger(__name__)

_SHM = Path("/dev/shm")
_NAME = re.compile(r"[A-Za-z0-9_][A-Za-z0-9._-]*")


def shared_memory_root(
    name: str, *, max_bytes: int, owner: int | None = None, mode: int = 0o700
) -> Path:
    """The directory ``/dev/shm/<name>``, made if missing, to open a ``Cache`` on.

    Every user of the machine can write to ``/dev/shm``, so one of them could make the
    directory first, then read or replace what is put there. It is therefore refused unless
    it is a real directory of *owner*'s (this process's user by default) that gives nobody
    more than *mode* does. A process reading another user's root names that user, and the
    mode they made it with.

    Where there is no ``/dev/shm`` (macOS, Windows) it is a directory in the user's
    temporary files, on disk, which the page cache serves from memory once read.

    Raises:
        ValueError: *name* is not one plain directory name, or *max_bytes* is more than the
            filesystem holds.
        FileNotFoundError: another user is named, and has not made the directory yet.
        PermissionError: the directory is a link, another user's, or open wider than *mode*.
    """
    if not _NAME.fullmatch(name):
        raise ValueError(f"not a directory name: {name!r}")
    parent = _SHM
    if not _SHM.is_dir():
        parent = Path(tempfile.gettempdir())
        logger.info("No %s here; %s is on disk", _SHM, parent / name)
    capacity = shutil.disk_usage(parent).total
    if max_bytes > capacity:
        hint = "; in Docker, start the container with a larger --shm-size" * (parent == _SHM)
        raise ValueError(f"{parent} holds {capacity} bytes, less than {max_bytes}{hint}")
    root = parent / name
    # Never made for another user: it would hold the name they are about to make.
    if os.name == "nt" or owner in (None, os.geteuid()):
        try:
            root.mkdir(mode=mode)
        except FileExistsError:
            pass
        else:
            root.chmod(mode)  # a mkdir's own is cut by the umask
    _check_ours(root, owner, mode)
    return root


def _check_ours(root: Path, owner: int | None, mode: int) -> None:
    info = root.lstat()
    if not stat.S_ISDIR(info.st_mode):
        raise PermissionError(f"{root} is not a directory")
    if os.name == "nt":
        return  # no POSIX owner or mode, and the temporary directory is the user's own
    expected = os.geteuid() if owner is None else owner
    if info.st_uid != expected:
        raise PermissionError(f"{root} belongs to user {info.st_uid}, not {expected}")
    if wider := stat.S_IMODE(info.st_mode) & 0o777 & ~mode:
        raise PermissionError(f"{root} is open wider than {mode:o}, by {wider:o}")
