"""The kernel's boot id: whether the machine went down since a cache was last opened."""

from __future__ import annotations

import ctypes
import sys
from pathlib import Path


def current_boot_id() -> str | None:
    """This boot's id, or ``None`` where the platform has none to read (Windows)."""
    try:
        if sys.platform == "linux":
            return Path("/proc/sys/kernel/random/boot_id").read_text().strip() or None
        if sys.platform == "darwin":
            buffer = ctypes.create_string_buffer(64)
            size = ctypes.c_size_t(len(buffer))
            libc = ctypes.CDLL(None)
            if libc.sysctlbyname(
                b"kern.bootsessionuuid", buffer, ctypes.byref(size), None, ctypes.c_size_t(0)
            ):
                return None
            return buffer.value.decode() or None
    except OSError:
        return None
    return None
