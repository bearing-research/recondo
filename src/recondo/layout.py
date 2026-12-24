"""Where an entry lives and what its files hold: ``docs/layout.md``, in code.

Pure functions, with no policy. ``fixtures/layout-v1.json`` pins them for every
implementation, in any language.
"""

from __future__ import annotations

import hashlib
import json
import math
import re
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import NamedTuple

VERSION_DIR = "v1"
BOOT_ID_FILE = "boot_id"

ARROW = "arrowstream"
BYTES = "bin"
KINDS = (ARROW, BYTES)

SIDECAR_SUFFIX = ".meta.json"
PIN_SUFFIX = ".pin"
TEMP_SUFFIX = ".tmp"

# An Arrow IPC stream opens with the continuation marker and closes with the end of
# stream: the marker again and a zero length.
STREAM_HEAD = b"\xff\xff\xff\xff"
STREAM_TAIL = b"\xff\xff\xff\xff\x00\x00\x00\x00"

# At most a SHA-512's, so every name stays under a filesystem's 255 bytes.
_HEX = re.compile(r"[0-9a-f]{32,128}")

type Json = str | int | float | bool | None | Sequence[Json] | Mapping[str, Json]
type Attrs = Mapping[str, Json]


class Sidecar(NamedTuple):
    size_bytes: int
    created_at: float
    attrs: Attrs


def tenant_prefix(tenant: str) -> str:
    return hashlib.sha256(tenant.encode()).hexdigest()[:8]


def entry_stem(tenant: str, key_hex: str) -> Path:
    """An entry's path below the root, without its extension.

    Raises:
        ValueError: *key_hex* is not 32 to 128 lowercase hex digits.
    """
    if not _HEX.fullmatch(key_hex):
        raise ValueError(f"a key is 32 to 128 lowercase hex digits, not {key_hex!r}")
    return Path(VERSION_DIR, tenant_prefix(tenant), key_hex[:2], key_hex[2:4], key_hex)


def encode_sidecar(kind: str, size_bytes: int, created_at: float, attrs: Attrs | None) -> bytes:
    """
    Raises:
        TypeError, ValueError: *attrs* is not JSON.
    """
    sidecar = {
        "kind": kind,
        "size_bytes": size_bytes,
        "created_at": created_at,
        "attrs": attrs or {},
    }
    return json.dumps(sidecar, ensure_ascii=False, allow_nan=False).encode()


def decode_sidecar(data: bytes) -> Sidecar | None:
    """What a reader needs of a sidecar, or ``None`` for a damaged one."""
    try:
        sidecar = json.loads(data)
        size, created_at = int(sidecar["size_bytes"]), float(sidecar["created_at"])
        attrs = sidecar.get("attrs")
    except (ValueError, KeyError, TypeError, OverflowError):
        return None
    if not math.isfinite(created_at):
        return None
    return Sidecar(size, created_at, attrs if isinstance(attrs, dict) else {})


def is_whole_stream(head: bytes, tail: bytes, size: int) -> bool:
    """Whether a file with these first 4 and last 8 bytes can be a whole IPC stream. It
    refuses a zeroed, empty or truncated file, not zeros in the middle of one."""
    return size >= len(STREAM_HEAD) + len(STREAM_TAIL) and (head, tail) == (
        STREAM_HEAD,
        STREAM_TAIL,
    )
