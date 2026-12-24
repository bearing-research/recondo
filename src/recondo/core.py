"""The cache: whole files under keys that always name the same bytes.

A key's promise is that its bytes never change, so nothing here is ever stale and two
writers of one key need no agreement: they wrote the same thing. Processes share a root
with no lock and no daemon. An entry appears whole by a rename, and a reader that loses a
race with an eviction has a miss.
"""

from __future__ import annotations

import errno
import io
import logging
import os
import re
import secrets
import shutil
import stat
import threading
import time
from collections.abc import Callable, Generator
from concurrent.futures import Future
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any, BinaryIO, Protocol

from recondo import layout
from recondo.boot import current_boot_id

logger = logging.getLogger(__name__)

# A kernel writes a dirty page back within about 30 s; what was put in the last minute
# before a crash may not have reached the disk.
_UNFLUSHED_SECONDS = 60
# A temp file this old is a dead writer's.
_DEAD_TEMP_SECONDS = 3600

_SHARD = re.compile(r"[0-9a-f]{2}")
_TENANT = re.compile(r"[0-9a-f]{8}")


class Key(Protocol):
    """What names an entry. ``hex()`` is the caller's own hash of everything that
    determines the bytes, the tenant included, as 32 to 128 lowercase hex digits."""

    @property
    def tenant(self) -> str: ...

    def hex(self) -> str: ...


@dataclass(frozen=True)
class Stats:
    """What one ``Cache`` instance did since it was opened. Other processes on the same
    root count their own."""

    hits: int = 0
    misses: int = 0
    # Of the entries handed out, a path's size included.
    bytes_served: int = 0
    bytes_written: int = 0
    evictions: int = 0
    bytes_evicted: int = 0


@dataclass(frozen=True)
class EvictionReport:
    evicted: int
    bytes_evicted: int
    # What is left in the root, sidecars included.
    size_bytes: int


@dataclass
class _Entry:
    path: Path
    tenant: str
    mtime: float
    # The entry's and its sidecar's.
    size: int
    pinned: bool


class _WriteFailed(Exception):
    """The disk refused a write, so the put is a miss. What the caller's own code raises,
    an ``OSError`` included, is not this and reaches the caller."""


@contextmanager
def _writing() -> Generator[None]:
    try:
        yield
    except OSError as exc:
        raise _WriteFailed(exc) from exc


class _File(io.FileIO):
    """Remembers a refused write, which an encoder may raise as an error of its own."""

    error: OSError | None = None

    def write(self, data: Any) -> int:
        try:
            return super().write(data)
        except OSError as exc:
            self.error = exc
            raise


class Cache:
    """A directory of entries, held to *max_bytes* by evicting the oldest.

    Any number of processes may open one *root*. It is made with *mode* if missing, and
    neither its mode nor its owner is changed if not; whoever can write to it decides what
    every reader gets, so share a root only with processes that may.

    A put that takes the root over *max_bytes* evicts the entries written first until
    *watermark* of it is used. An entry younger than *grace_seconds* stays, since whoever
    put it may be about to read it, so a burst can pass the cap by what it wrote in that
    time. Use a lower watermark for a root in memory. Another process's puts are counted
    at the next eviction.

    Nothing is fsynced. The first open after the machine went down drops what was put in
    the last minute before that.
    """

    def __init__(
        self,
        root: str | os.PathLike[str],
        *,
        max_bytes: int,
        watermark: float = 0.8,
        grace_seconds: float = 10,
        mode: int = 0o700,
    ):
        if max_bytes <= 0:
            raise ValueError("max_bytes must be positive")
        if not 0 < watermark <= 1:
            raise ValueError("watermark must be over 0 and at most 1")
        self.root = Path(root)
        self.max_bytes = max_bytes
        self._target = int(max_bytes * watermark)
        self._grace = grace_seconds
        self._version = self.root / layout.VERSION_DIR

        # Guards every counter below, and is never held over I/O.
        self._lock = threading.Lock()
        self._counts: dict[str, dict[str, int]] = {}
        self._size = 0
        self._put_during_walk = 0
        self._next_eviction = 0.0
        self._flights: dict[Path, Future[bytes]] = {}
        # Held over a walk: one at a time.
        self._evicting = threading.Lock()

        self.root.mkdir(parents=True, exist_ok=True, mode=mode)
        self._version.mkdir(exist_ok=True)
        self._drop_unflushed()
        self._size = sum(e.size for e in self._walk())

    # Reading

    def get_bytes(self, key: Key) -> bytes | None:
        """The entry, or ``None`` on a miss. A damaged entry is a miss, and is removed."""
        data = self._read(key)
        self._count_read(key, None if data is None else len(data))
        return data

    def get_path(self, key: Key) -> Path | None:
        """The entry's file, checked as :meth:`get_bytes` checks it, or ``None`` on a miss.

        Read it, never write to it. It can be evicted at any moment, so an open that finds
        no file is a miss. A mapping or a descriptor already open stays good.
        """
        found = self._find(key)
        self._count_read(key, None if found is None else found[1])
        return None if found is None else found[0]

    def contains(self, key: Key) -> bool:
        """Whether the entry is there and whole. Counted neither as a hit nor a miss."""
        return self._find(key) is not None

    def get_or_compute(
        self,
        key: Key,
        compute: Callable[[], bytes],
        *,
        kind: str = layout.BYTES,
        attrs: dict[str, Any] | None = None,
    ) -> bytes:
        """The entry, or what *compute* returns, stored.

        Threads that miss on one key together run *compute* once and share its result or
        its error; two processes may each run it. *compute* must not ask for its own key.
        """
        data = self.get_bytes(key)
        if data is not None:
            return data
        stem = self._stem(key)
        with self._lock:
            flight = self._flights.get(stem)
            leading = flight is None
            if flight is None:
                flight = self._flights[stem] = Future()
        if not leading:
            return flight.result()
        try:
            # Another thread may have stored it between the miss and here.
            data = self._read(key)
            if data is None:
                data = compute()
                self.put_bytes(key, data, kind=kind, attrs=attrs)
        except BaseException as exc:
            flight.set_exception(exc)
            raise
        else:
            flight.set_result(data)
            return data
        finally:
            with self._lock:
                del self._flights[stem]

    # Writing

    def put_bytes(
        self,
        key: Key,
        data: bytes | memoryview,
        *,
        kind: str = layout.BYTES,
        attrs: dict[str, Any] | None = None,
    ) -> None:
        """Store *data*. An entry already there is kept: its bytes are these.

        A put the disk refuses is logged and leaves a miss; it never raises. Nor is an
        entry over *max_bytes* stored. *attrs* is JSON for people to read in the sidecar.

        Raises:
            ValueError: *kind* is ``arrowstream`` and *data* is not a whole IPC stream, or
                *key* is not 32 to 128 lowercase hex digits.
        """
        self.put_stream(key, lambda file: file.write(data), kind=kind, attrs=attrs)

    def put_stream(
        self,
        key: Key,
        write: Callable[[BinaryIO], object],
        *,
        kind: str = layout.BYTES,
        attrs: dict[str, Any] | None = None,
    ) -> None:
        """:meth:`put_bytes` of what *write* writes to the binary file it is given, so an
        entry need not fit in memory. *write* is not called when the entry is already there,
        and what it raises of its own is raised here."""

        def fill(temp: Path) -> None:
            with _writing():
                raw = _File(temp, "x")
            try:
                with io.BufferedWriter(raw) as file:
                    write(file)
            except Exception:
                if raw.error is None:
                    raise
            if raw.error is not None:
                raise _WriteFailed(raw.error)

        self._put(key, fill, kind, attrs)

    def put_file(
        self,
        key: Key,
        src: str | os.PathLike[str],
        *,
        kind: str = layout.BYTES,
        attrs: dict[str, Any] | None = None,
    ) -> None:
        """:meth:`put_bytes` of the file *src*, which is handed over: renamed into place
        when it is on the root's filesystem, copied and removed when not. It is left where
        it was only if the put failed.

        Raises:
            ValueError: *src* is not a regular file (a link is not), or as
                :meth:`put_bytes`.
        """
        src = Path(src)
        if not stat.S_ISREG(src.lstat().st_mode):
            raise ValueError(f"not a regular file: {src}")

        def fill(temp: Path) -> None:
            with _writing():
                try:
                    os.replace(src, temp)
                except OSError as exc:
                    if exc.errno != errno.EXDEV:
                        raise
                    shutil.copyfile(src, temp)
                # A rename keeps the time the file was written, and the entry is put now.
                os.utime(temp)

        def give_back(temp: Path) -> None:
            if temp.exists() and not src.exists():
                os.replace(temp, src)

        if self._put(key, fill, kind, attrs, undo=give_back):
            src.unlink(missing_ok=True)

    def _put(
        self,
        key: Key,
        fill: Callable[[Path], None],
        kind: str,
        attrs: dict[str, Any] | None,
        undo: Callable[[Path], None] | None = None,
    ) -> bool:
        """Whether the entry is there now."""
        if kind not in layout.KINDS:
            raise ValueError(f"kind is one of {', '.join(layout.KINDS)}, not {kind!r}")
        stem = self._stem(key)
        # Refuses attrs that are not JSON before anything is written.
        layout.encode_sidecar(kind, 0, 0.0, attrs)
        entry = _with_suffix(stem, f".{kind}")
        if self._find(key) is not None:
            return True
        temp = _with_suffix(stem, f".{secrets.token_hex(8)}{layout.TEMP_SUFFIX}")
        try:
            with _writing():
                stem.parent.mkdir(parents=True, exist_ok=True)
            fill(temp)
            with _writing():
                if kind == layout.ARROW and _check_file(temp, kind) is None:
                    raise ValueError("not a whole Arrow IPC stream")
                info = temp.stat()
                sidecar = layout.encode_sidecar(kind, info.st_size, info.st_mtime, attrs)
                size = info.st_size + len(sidecar)
                if size > self.max_bytes:
                    logger.warning("Not cached: %s is %d bytes, over the cap", stem.name, size)
                    return False
                placed = _place(temp, entry)
                if placed:
                    try:
                        self._write_sidecar(stem, sidecar)
                    except OSError:
                        # Back to the temp file, which put_file gives back.
                        os.replace(entry, temp)
                        raise
        except _WriteFailed as exc:
            logger.warning("Not cached: %s could not be written: %s", stem.name, exc)
            return False
        finally:
            if undo is not None:
                undo(temp)
            _unlink(temp)
        if placed:
            self._count_put(key, info.st_size, size)
        return True

    def _write_sidecar(self, stem: Path, sidecar: bytes) -> None:
        temp = _with_suffix(stem, f".{secrets.token_hex(8)}{layout.TEMP_SUFFIX}")
        try:
            temp.write_bytes(sidecar)
            _place(temp, _with_suffix(stem, layout.SIDECAR_SUFFIX))
        finally:
            _unlink(temp)

    # Removing

    def delete(self, key: Key) -> bool:
        """Remove the entry, pinned or not. Whether there was one to remove."""
        stem = self._stem(key)
        removed = 0
        for kind in layout.KINDS:
            removed += _remove(_with_suffix(stem, f".{kind}"))
        _unlink(_with_suffix(stem, layout.PIN_SUFFIX))
        with self._lock:
            self._size -= removed
        return removed > 0

    def evict(self, *, to_bytes: int | None = None) -> EvictionReport:
        """Remove the entries written first until at most *to_bytes* are used, by default
        what the watermark leaves. Pinned and just-written entries stay."""
        with self._evicting:
            return self._evict(self._target if to_bytes is None else to_bytes)

    def clear(self) -> None:
        """Remove every entry, pinned ones too."""
        with self._evicting:
            entries = list(self._begin_walk())
            left = 0
            for entry in entries:
                stem = _stem_of(entry.path)
                if _remove(entry.path) or not entry.path.exists():
                    _unlink(_with_suffix(stem, layout.PIN_SUFFIX))
                else:
                    left += entry.size
            self._end_walk(left)

    def _evict(self, target: int) -> EvictionReport:
        entries = sorted(self._begin_walk(), key=lambda e: e.mtime)
        size = sum(e.size for e in entries)
        settled = time.time() - self._grace
        evicted = freed = 0
        for entry in entries:
            if size <= target or entry.mtime > settled:
                break
            if entry.pinned:
                continue
            _remove(entry.path)
            if entry.path.exists():
                continue  # Windows keeps a file someone has open
            size -= entry.size
            evicted += 1
            freed += entry.size
            self._count(entry.tenant, evictions=1, bytes_evicted=entry.size)
        self._end_walk(size)
        return EvictionReport(evicted, freed, size)

    def _begin_walk(self) -> Generator[_Entry]:
        with self._lock:
            self._put_during_walk = 0
        return self._walk()

    def _end_walk(self, size: int) -> None:
        with self._lock:
            # A put the walk also saw counts twice until the next one: early, never late.
            self._size = size + self._put_during_walk
            if self._size > self.max_bytes:
                # What is left is pinned, in use or too young. Another walk before the
                # young have aged would find the same, once for every put.
                self._next_eviction = time.monotonic() + max(self._grace, 1)

    def _walk(self) -> Generator[_Entry]:
        """Every entry, removing on the way what dead writers left."""
        now = time.time()
        for tenant in _subdirectories(self._version, _TENANT):
            for outer in _subdirectories(tenant, _SHARD):
                for shard in _subdirectories(outer, _SHARD):
                    yield from self._walk_shard(shard, tenant.name, now)

    def _walk_shard(self, shard: Path, tenant: str, now: float) -> Generator[_Entry]:
        files: dict[str, os.stat_result] = {}
        try:
            with os.scandir(shard) as listing:
                for item in listing:
                    try:
                        files[item.name] = item.stat(follow_symlinks=False)
                    except OSError:
                        continue  # gone since it was listed
        except OSError:
            return
        for name, info in files.items():
            stem, _, suffix = name.partition(".")
            if suffix in layout.KINDS:
                sidecar = files.get(stem + layout.SIDECAR_SUFFIX)
                yield _Entry(
                    path=shard / name,
                    tenant=tenant,
                    mtime=info.st_mtime,
                    size=info.st_size + (sidecar.st_size if sidecar else 0),
                    pinned=stem + layout.PIN_SUFFIX in files,
                )
            elif name.endswith(layout.TEMP_SUFFIX):
                if now - info.st_mtime > _DEAD_TEMP_SECONDS:
                    _unlink(shard / name)
            elif name.endswith(layout.SIDECAR_SUFFIX):
                orphan = not any(f"{stem}.{kind}" in files for kind in layout.KINDS)
                # An eviction or a put in progress leaves one alone for a moment.
                if orphan and now - info.st_mtime > _DEAD_TEMP_SECONDS:
                    _unlink(shard / name)

    def _drop_unflushed(self) -> None:
        """On the first open since the machine went down, remove what was put in the last
        minute before: its bytes may never have reached the disk."""
        boot_id = current_boot_id()
        if boot_id is None:
            logger.info("No boot id here: a torn entry is caught only by its markers or size")
            return
        marker = self._version / layout.BOOT_ID_FILE
        try:
            last = marker.read_text()
        except (OSError, ValueError):
            last = None
        if last == boot_id:
            return
        if last is not None:
            newest = 0.0
            last_minute: list[tuple[float, _Entry]] = []
            for entry in sorted(self._walk(), key=lambda e: e.mtime, reverse=True):
                # No entry was put after its mtime, so the rest were all put earlier still.
                if entry.mtime < newest - _UNFLUSHED_SECONDS:
                    break
                created = _created_at(entry)
                newest = max(newest, created)
                last_minute.append((created, entry))
            dropped = [e for created, e in last_minute if created >= newest - _UNFLUSHED_SECONDS]
            for entry in dropped:
                _remove(entry.path)
            logger.info("The machine restarted: dropped %d entries put just before", len(dropped))
        temp = self._version / f"{layout.BOOT_ID_FILE}.{secrets.token_hex(8)}{layout.TEMP_SUFFIX}"
        try:
            temp.write_text(boot_id)
            os.replace(temp, marker)
        except OSError as exc:
            _unlink(temp)
            logger.warning("The boot id could not be recorded: %s", exc)

    # Counting

    @property
    def size_bytes(self) -> int:
        """The entries' and sidecars' size, as this instance knows it."""
        with self._lock:
            return self._size

    def stats(self, tenant: str | None = None) -> Stats:
        """The counts of *tenant*, or of all of them."""
        with self._lock:
            if tenant is not None:
                return Stats(**self._counts.get(layout.tenant_prefix(tenant), {}))
            total: dict[str, int] = {}
            for counts in self._counts.values():
                for name, count in counts.items():
                    total[name] = total.get(name, 0) + count
            return Stats(**total)

    def _count(self, tenant: str, **counts: int) -> None:
        with self._lock:
            mine = self._counts.setdefault(tenant, {})
            for name, count in counts.items():
                mine[name] = mine.get(name, 0) + count

    def _count_read(self, key: Key, size: int | None) -> None:
        tenant = layout.tenant_prefix(key.tenant)
        if size is None:
            self._count(tenant, misses=1)
        else:
            self._count(tenant, hits=1, bytes_served=size)

    def _count_put(self, key: Key, entry_size: int, size: int) -> None:
        self._count(layout.tenant_prefix(key.tenant), bytes_written=entry_size)
        with self._lock:
            self._size += size
            self._put_during_walk += size
            over = self._size > self.max_bytes and time.monotonic() >= self._next_eviction
        # Another thread's walk will count this put.
        if over and self._evicting.acquire(blocking=False):
            try:
                self._evict(self._target)
            finally:
                self._evicting.release()

    # Finding

    def _stem(self, key: Key) -> Path:
        return self.root / layout.entry_stem(key.tenant, key.hex())

    def _find(self, key: Key) -> tuple[Path, int] | None:
        """The entry's file and size, if it is there and whole."""
        return self._look(key, _check_file)

    def _read(self, key: Key) -> bytes | None:
        return self._look(key, _read_whole)

    def _look[T](self, key: Key, read: Callable[[Path, str], T | None]) -> T | None:
        """What *read* makes of the entry's file; its ``None`` is a damaged entry."""
        stem = self._stem(key)
        for kind in layout.KINDS:
            path = _with_suffix(stem, f".{kind}")
            try:
                found = read(path, kind)
            except OSError:
                # Not there; or unreadable for now (out of descriptors), and kept.
                continue
            if found is not None:
                return found
            self._drop_damaged(path)
        return None

    def _drop_damaged(self, path: Path) -> None:
        logger.warning("A damaged entry is removed: %s", path)
        removed = _remove(path)
        with self._lock:
            self._size -= removed


def _with_suffix(stem: Path, suffix: str) -> Path:
    return stem.with_name(stem.name + suffix)


def _stem_of(path: Path) -> Path:
    return path.with_name(path.name.partition(".")[0])


def _check_file(path: Path, kind: str) -> tuple[Path, int] | None:
    if kind == layout.ARROW:
        with open(path, "rb") as file:
            size = os.fstat(file.fileno()).st_size
            head = file.read(len(layout.STREAM_HEAD))
            file.seek(max(0, size - len(layout.STREAM_TAIL)))
            whole = layout.is_whole_stream(head, file.read(), size)
    else:
        size = path.stat().st_size
        whole = _sidecar_agrees(path, size)
    return (path, size) if whole else None


def _read_whole(path: Path, kind: str) -> bytes | None:
    data = path.read_bytes()
    if kind == layout.ARROW:
        whole = layout.is_whole_stream(data[:4], data[-8:], len(data))
    else:
        whole = _sidecar_agrees(path, len(data))
    return data if whole else None


def _sidecar(path: Path) -> tuple[int, float] | None:
    """The size and time in the sidecar of the entry at *path*, if there is a whole one."""
    try:
        data = _with_suffix(_stem_of(path), layout.SIDECAR_SUFFIX).read_bytes()
    except OSError:
        return None
    return layout.decode_sidecar(data)


def _sidecar_agrees(path: Path, size: int) -> bool:
    """Whether the entry has the size it was put with, which its sidecar, if any, holds."""
    sidecar = _sidecar(path)
    return sidecar is None or sidecar[0] == size


def _created_at(entry: _Entry) -> float:
    """When *entry* was put. Its mtime can only be later: a reader may move it on a hit."""
    sidecar = _sidecar(entry.path)
    return entry.mtime if sidecar is None else min(sidecar[1], entry.mtime)


def _place(temp: Path, path: Path) -> bool:
    """Rename *temp* onto *path*. ``False`` when another writer's file is there and in use,
    which Windows does not let be replaced: its bytes are the same."""
    try:
        os.replace(temp, path)
    except PermissionError:
        if not path.exists():
            raise
        return False
    return True


def _unlink(path: Path) -> bool:
    """Remove a file if that can be done now. Whether it was there and is gone."""
    try:
        path.unlink()
    except OSError:
        return False  # not there; or, on Windows, open in some process
    return True


def _remove(path: Path) -> int:
    """Remove an entry, then its sidecar. The bytes that freed."""
    sidecar = _with_suffix(_stem_of(path), layout.SIDECAR_SUFFIX)
    freed = _size_of(path)
    if not _unlink(path):
        return 0
    beside = _size_of(sidecar)
    return freed + (beside if _unlink(sidecar) else 0)


def _size_of(path: Path) -> int:
    try:
        return path.stat().st_size
    except OSError:
        return 0


def _subdirectories(path: Path, name: re.Pattern[str]) -> list[Path]:
    try:
        with os.scandir(path) as listing:
            return [
                Path(item.path)
                for item in listing
                if name.fullmatch(item.name) and item.is_dir(follow_symlinks=False)
            ]
    except OSError:
        return []
