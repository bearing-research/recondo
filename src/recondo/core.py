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
import weakref
from collections.abc import Buffer, Callable, Generator
from concurrent.futures import CancelledError, Future
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import BinaryIO, Protocol

from recondo import layout
from recondo.boot import current_boot_id

logger = logging.getLogger(__name__)

# A kernel writes a dirty page back within about 30 s; what was put in the last minute
# before a crash may not have reached the disk.
_UNFLUSHED_SECONDS = 60
# How far behind an entry's mtime may be before a use moves it: the order of eviction needs
# no better, and most hits are then spared the write.
_USE_RECORDED_SECONDS = 60
# A temp file this old is a dead writer's.
_DEAD_TEMP_SECONDS = 3600
# What a filesystem allots by. The smallest entry takes one of these, and its sidecar
# another, whatever their length.
_BLOCK = 4096
# A time further ahead than this was taken from a clock that has been set back since.
_CLOCK_SLACK_SECONDS = 60
_TOO_LARGE = "larger than the whole cache may be"
_NO_SPACE = (errno.ENOSPC, errno.EDQUOT)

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
    # What is left in the root, as ``Cache.size_bytes`` counts it.
    size_bytes: int


@dataclass(frozen=True)
class Entry:
    """One entry, as :meth:`Cache.entries` lists it."""

    # Its name without the extension is the key's hex.
    path: Path
    size_bytes: int
    created_at: float
    # As they were put; none if the sidecar is missing or damaged.
    attrs: layout.Attrs


@dataclass
class _Found:
    path: Path
    tenant: str
    mtime: float
    # The entry's own bytes, and the disk its file and its sidecar take.
    length: int
    size: int
    pinned: bool


class _WriteFailed(Exception):
    """The disk refused a write, so the put is a miss. What the caller's own code raises,
    an ``OSError`` included, is not this and reaches the caller."""

    def __init__(self, error: OSError):
        super().__init__(error)
        self.error = error


@contextmanager
def _writing() -> Generator[None]:
    try:
        yield
    except OSError as exc:
        raise _WriteFailed(exc) from exc


class _File(io.FileIO):
    """Remembers a refused write, which an encoder may raise as an error of its own, and
    refuses one past *limit* itself, before the disk is full of what cannot be stored."""

    def __init__(self, path: Path, mode: str, limit: int):
        super().__init__(path, mode)
        self._left = limit
        self.error: OSError | None = None

    def write(self, data: Buffer) -> int:
        try:
            self._left -= memoryview(data).nbytes
            if self._left < 0:
                raise OSError(errno.EFBIG, _TOO_LARGE)
            return super().write(data)
        except OSError as exc:
            self.error = exc
            raise


class Cache:
    """A directory of entries, held to *max_bytes* by evicting the least recently used.

    Any number of processes may open one *root*. It is made with *mode* if missing, and
    neither its mode nor its owner is changed if not; whoever can write to it decides what
    every reader gets, so share a root only with processes that may. What is put in it is
    open to whom the root is. If it is removed while this is open, puts are misses.

    A put that takes the root over *max_bytes* evicts the entries used longest ago until
    *watermark* of it is used, and one the filesystem has no room for makes room for the
    next. A use is a put or a hit, in any process, and is recorded in the entry's mtime at
    most once a minute, so two uses closer than that may count in either order; one that may
    not be recorded, on another user's entry, is served all the same.
    An entry whose last recorded use is within *grace_seconds* stays, since whoever put it may
    be about to read it, so a burst can pass the cap by what it used in that time. Use a lower
    watermark for a root in memory. Each process looks at what the others put once for
    every tenth of the cap it puts itself, so each can pass the cap by that much too.

    *on_evict* is given the report of each eviction here that removed something, in the
    thread whose put or :meth:`evict` it was. That gets what it raises, once the put is done.

    Nothing is fsynced: the first open after the machine went down drops what was put in the
    last minute before that. Where the platform does not say that it did (Windows), each
    entry is flushed to the disk instead, which makes a put slower.
    """

    def __init__(
        self,
        root: str | os.PathLike[str],
        *,
        max_bytes: int,
        watermark: float = 0.8,
        grace_seconds: float = 10,
        mode: int = 0o700,
        on_evict: Callable[[EvictionReport], object] | None = None,
    ):
        if max_bytes < 2 * _BLOCK:
            raise ValueError(f"max_bytes must be at least {2 * _BLOCK}, one entry's room")
        if not 0 < watermark <= 1:
            raise ValueError("watermark must be over 0 and at most 1")
        self.root = Path(root)
        self.max_bytes = max_bytes
        self._watermark = watermark
        # Of an entry, beside its sidecar.
        self._largest = max_bytes // _BLOCK * _BLOCK - _BLOCK
        self._grace = grace_seconds
        self._on_evict = on_evict
        self._version = self.root / layout.VERSION_DIR

        self._counts: dict[str, dict[str, int]] = {}
        self._size = 0
        self._put_since_walk = 0
        self._no_room = False
        self._next_walk = 0.0
        self._start()

        try:
            self.root.mkdir(parents=True, mode=mode)
        except FileExistsError:
            pass
        else:
            _set_mode(self.root, mode)  # a mkdir's own is cut by the umask
        # Windows shows a folder with the read-only attribute, which does not stop a write in
        # it, as 555, and removes no file that has the attribute.
        self._mode = stat.S_IMODE(self.root.stat().st_mode) | stat.S_IWUSR
        try:
            self._make_directory(self._version)
        except PermissionError:
            pass  # another user's, who has not opened it yet: empty until they do
        self._boot_id = current_boot_id()
        if self._boot_id is not None:
            self._drop_unflushed(self._boot_id)
        self._size = sum(e.size for e in self._walk())
        _open_caches.add(self)

    def _start(self) -> None:
        """What a new process must have of its own. A fork copies a lock another thread
        held, and the promise of a computation that is not running in the child."""
        # Guards every counter, and is never held over I/O.
        self._lock = threading.Lock()
        self._flights: dict[Path, Future[bytes]] = {}
        # Held over a walk: one at a time.
        self._evicting = threading.Lock()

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
        found = self._find(key, use=True)
        self._count_read(key, None if found is None else found[1])
        return None if found is None else found[0]

    def contains(self, key: Key) -> bool:
        """Whether the entry is there and whole. Neither a hit nor a miss, nor a use."""
        return self._find(key) is not None

    def get_or_compute(
        self,
        key: Key,
        compute: Callable[[], bytes],
        *,
        kind: str = layout.BYTES,
        attrs: layout.Attrs | None = None,
    ) -> bytes:
        """The entry, or what *compute* returns, stored.

        Threads that miss on one key together run *compute* once and share its result. If it
        fails, the thread that ran it raises, and another of them tries. Two processes may
        each run it. *compute* must not ask for its own key.
        """
        data = self.get_bytes(key)
        stem = self._stem(key)
        while data is None:
            with self._lock:
                flight = self._flights.get(stem)
                leading = flight is None
                if flight is None:
                    flight = self._flights[stem] = Future()
            if not leading:
                try:
                    return flight.result()
                except CancelledError:
                    continue  # the thread that ran it failed
            try:
                # Another thread may have stored it between the miss and here.
                data = self._read(key)
                if data is None:
                    data = compute()
                    self.put_bytes(key, data, kind=kind, attrs=attrs)
                flight.set_result(data)
            finally:
                with self._lock:
                    del self._flights[stem]
                flight.cancel()  # does nothing to one that has its result
        return data

    # Writing

    def put_bytes(
        self,
        key: Key,
        data: bytes | memoryview,
        *,
        kind: str = layout.BYTES,
        attrs: layout.Attrs | None = None,
    ) -> None:
        """Store *data*. An entry already there is kept: its bytes are these.

        A put the disk refuses is logged and leaves a miss; it does not raise. So is an entry
        larger than *max_bytes*. *attrs* is JSON for people to read in the sidecar.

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
        attrs: layout.Attrs | None = None,
    ) -> None:
        """:meth:`put_bytes` of what *write* writes to the binary file it is given, so an
        entry need not fit in memory. *write* is not called when the entry is already there,
        and what it raises of its own is raised here."""

        def fill(temp: Path) -> None:
            with _writing():
                raw = _File(temp, "x", self._largest)
            try:
                with io.BufferedWriter(raw) as file:
                    write(file)
            finally:
                # In place of whatever the encoder made of it.
                if raw.error is not None:
                    raise _WriteFailed(raw.error)

        self._put(key, fill, kind, attrs)
        self._evict_if_due()

    def put_file(
        self,
        key: Key,
        src: str | os.PathLike[str],
        *,
        kind: str = layout.BYTES,
        attrs: layout.Attrs | None = None,
    ) -> None:
        """:meth:`put_bytes` of the file *src*, which is handed over: renamed into place
        when it is on the root's filesystem, copied and removed when not. It is left where
        it was if the put failed, or if it was copied and cannot be removed.

        Raises:
            ValueError: *src* is not a regular file (a link is not), or as
                :meth:`put_bytes`.
        """
        src = Path(src)
        info = src.lstat()
        if not stat.S_ISREG(info.st_mode):
            raise ValueError(f"not a regular file: {src}")

        def fill(temp: Path) -> None:
            with _writing():
                if info.st_size > self._largest:
                    raise OSError(errno.EFBIG, _TOO_LARGE)
                try:
                    # The entry is put now, whenever its file was written; and an old temp
                    # file is a dead writer's to any walk, so this is before the rename.
                    os.utime(src)
                    os.replace(src, temp)
                except OSError:
                    # On another filesystem, or not ours to change.
                    shutil.copyfile(src, temp)

        def give_back(temp: Path) -> None:
            if temp.exists() and not src.exists():
                os.replace(temp, src)

        if self._put(key, fill, kind, attrs, undo=give_back):
            try:
                src.unlink(missing_ok=True)
            except OSError as exc:
                logger.warning("Cached, but %s could not be removed: %s", src, exc)
        self._evict_if_due()

    def _put(
        self,
        key: Key,
        fill: Callable[[Path], None],
        kind: str,
        attrs: layout.Attrs | None,
        undo: Callable[[Path], None] | None = None,
    ) -> bool:
        """Whether the entry is there now. The caller's last step is :meth:`_evict_if_due`."""
        if kind not in layout.KINDS:
            raise ValueError(f"kind is one of {', '.join(layout.KINDS)}, not {kind!r}")
        stem = self._stem(key)
        # Refuses attrs that are not JSON before anything is written.
        layout.encode_sidecar(kind, 0, 0.0, attrs)
        entry = _with_suffix(stem, f".{kind}")
        if self._find(key, use=True) is not None:
            return True
        temp = _with_suffix(stem, f".{secrets.token_hex(8)}{layout.TEMP_SUFFIX}")
        try:
            with _writing():
                # Not the root: made again here it would have neither its mode nor its owner.
                for directory in reversed(stem.relative_to(self.root).parents[:-1]):
                    made = self._make_directory(self.root / directory)
                    if (
                        made
                        and self._boot_id is not None
                        and self.root / directory == self._version
                    ):
                        # Someone emptied the root, and the marker went with the rest.
                        self._write_boot_id(self._boot_id)
            fill(temp)
            with _writing():
                if kind == layout.ARROW and _check_file(temp, kind) is None:
                    raise ValueError("not a whole Arrow IPC stream")
                if self._boot_id is None:
                    _flush(temp)
                _set_mode(temp, self._mode & 0o666)
                info = temp.stat()
                sidecar = layout.encode_sidecar(kind, info.st_size, info.st_mtime, attrs)
                placed = self._place(temp, entry, key)
                if placed:
                    try:
                        self._write_sidecar(stem, sidecar)
                    except OSError:
                        # Back to the temp file, which put_file gives back.
                        os.replace(entry, temp)
                        raise
        except _WriteFailed as exc:
            logger.warning("Not cached: %s could not be written: %s", stem.name, exc)
            if exc.error.errno in _NO_SPACE:
                self._no_room = True
            return False
        finally:
            if undo is not None:
                undo(temp)
            _unlink(temp)
        if placed:
            self._count_put(key, info.st_size, _disk(info.st_size) + _disk(len(sidecar)))
        return True

    def _place(self, temp: Path, entry: Path, key: Key) -> bool:
        """Rename *temp* onto *entry*. ``False`` when another writer's is there and in use,
        which Windows does not let be replaced: its bytes are the same."""
        try:
            os.replace(temp, entry)
        except PermissionError:
            if self._find(key) is None:
                raise  # nothing is there, or a damaged entry that is in use
            return False
        return True

    def _write_sidecar(self, stem: Path, sidecar: bytes) -> None:
        temp = _with_suffix(stem, f".{secrets.token_hex(8)}{layout.TEMP_SUFFIX}")
        try:
            temp.write_bytes(sidecar)
            _set_mode(temp, self._mode & 0o666)
            path = _with_suffix(stem, layout.SIDECAR_SUFFIX)
            try:
                os.replace(temp, path)
            except PermissionError:
                if not path.exists():
                    raise
                # Windows, when a reader has the last one open: it says the same.
        finally:
            _unlink(temp)

    def _make_directory(self, path: Path) -> bool:
        """Whether it was not there."""
        try:
            path.mkdir()
        except FileExistsError:
            return False
        _set_mode(path, self._mode)
        return True

    # Removing

    def delete(self, key: Key) -> bool:
        """Remove the entry, pinned or not. Whether there was one to remove."""
        stem = self._stem(key)
        removed = 0
        for kind in layout.KINDS:
            removed += _remove(_with_suffix(stem, f".{kind}"))
        _unlink(_with_suffix(stem, layout.PIN_SUFFIX))
        self._uncount(removed)
        return removed > 0

    def evict(self, *, to_bytes: int | None = None) -> EvictionReport:
        """Remove the entries used longest ago until at most *to_bytes* are taken, by default
        what the watermark leaves. Pinned and just-used entries stay."""
        with self._evicting:
            report, _ = self._evict(self._target if to_bytes is None else to_bytes)
        self._report(report)
        return report

    def _report(self, report: EvictionReport) -> None:
        if report.evicted and self._on_evict is not None:
            self._on_evict(report)

    def clear(self) -> int:
        """Remove every entry, pinned ones too. How many are left: ones the system would not
        remove, such as one in use on Windows.

        Raises:
            OSError: a directory could not be listed. What the others held is removed.
        """
        unlisted: list[OSError] = []
        with self._evicting:
            entries = list(self._begin_walk(unlisted))
            left = kept = 0
            for entry in entries:
                stem = _stem_of(entry.path)
                if _remove(entry.path) or not entry.path.exists():
                    _unlink(_with_suffix(stem, layout.PIN_SUFFIX))
                else:
                    left += entry.size
                    kept += 1
            if unlisted:
                raise unlisted[0]
            self._end_walk(left)
        return kept

    def _evict_if_due(self) -> None:
        """After a put: if it is time to, look at what is in the root, and evict if it is over
        the cap, or if the filesystem had no room, which other files may be taking."""
        with self._lock:
            full, self._no_room = self._no_room, False
            # A walk counts what other processes put as well.
            due = self._size > self.max_bytes or self._put_since_walk > self.max_bytes // 10
        if not (due or full):
            return
        if time.monotonic() < self._next_walk or not self._evicting.acquire(blocking=False):
            return  # another thread's walk is this one's too
        try:
            report, gone = self._evict(self._target, over=0 if full else self.max_bytes, full=full)
            if report.size_bytes > self.max_bytes or (full and not gone):
                # What is left is pinned, open or used too lately. Another walk before that
                # has aged would find the same, once for every put.
                self._next_walk = time.monotonic() + max(self._grace, 1)
        finally:
            self._evicting.release()
        self._report(report)

    @property
    def _target(self) -> int:
        return int(self.max_bytes * self._watermark)

    def _evict(
        self, target: int, *, over: int = 0, full: bool = False
    ) -> tuple[EvictionReport, int]:
        """What this removed, and how many entries went, another process's evictions of what
        this walk listed among them."""
        listed = list(self._begin_walk())
        # Not before the walk, or what was used late in a long one looks ahead of the clock.
        now = time.time()

        def last_used(entry: _Found) -> float:
            # Of an entry from a clock that was ahead nothing is known: it goes first.
            return 0.0 if entry.mtime > now + _CLOCK_SLACK_SECONDS else entry.mtime

        entries = sorted(listed, key=last_used)
        size = sum(e.size for e in entries)
        if full:
            target = min(target, int(size * self._watermark))
        evicted = freed = gone = 0
        for entry in entries if size > over else ():
            if size <= target or last_used(entry) > now - self._grace:
                break
            if entry.pinned or _used_since(entry):
                continue
            removed = _remove(entry.path)
            if not removed and entry.path.exists():
                continue  # Windows keeps a file someone has open
            size -= entry.size
            gone += 1
            if not removed:
                continue  # another process's eviction got there first
            evicted += 1
            freed += entry.size
            self._count(entry.tenant, evictions=1, bytes_evicted=entry.size)
        self._end_walk(size)
        return EvictionReport(evicted, freed, size), gone

    def entries(self) -> Generator[Entry]:
        """Every entry in the root, of every tenant and process, in no order. It reads each
        sidecar, so it is for people and reports; one evicted meanwhile may be listed."""
        for found in self._walk():
            sidecar = _sidecar(found.path)
            yield Entry(
                path=found.path,
                size_bytes=found.length,
                created_at=found.mtime if sidecar is None else sidecar.created_at,
                attrs={} if sidecar is None else sidecar.attrs,
            )

    def _begin_walk(self, unlisted: list[OSError] | None = None) -> Generator[_Found]:
        with self._lock:
            self._put_since_walk = 0
        return self._walk(unlisted)

    def _end_walk(self, size: int) -> None:
        with self._lock:
            # A put the walk also saw counts twice until the next one: early, never late.
            self._size = size + self._put_since_walk

    def _walk(self, unlisted: list[OSError] | None = None) -> Generator[_Found]:
        """Every entry, removing on the way what dead writers left. Why a directory could not
        be listed is added to *unlisted*, for a caller that may not miss an entry."""
        now = time.time()
        errors = [] if unlisted is None else unlisted
        for tenant in _subdirectories(self._version, _TENANT, errors):
            for outer in _subdirectories(tenant, _SHARD, errors):
                for shard in _subdirectories(outer, _SHARD, errors):
                    yield from self._walk_shard(shard, tenant.name, now, errors)

    def _walk_shard(
        self, shard: Path, tenant: str, now: float, errors: list[OSError]
    ) -> Generator[_Found]:
        files: dict[str, os.stat_result] = {}
        try:
            with os.scandir(shard) as listing:
                for item in listing:
                    try:
                        files[item.name] = item.stat(follow_symlinks=False)
                    except FileNotFoundError:
                        continue  # gone since it was listed
        except FileNotFoundError:
            return
        except OSError as exc:
            errors.append(exc)
            return
        for name, info in files.items():
            stem, _, suffix = name.partition(".")
            if suffix in layout.KINDS:
                sidecar = files.get(stem + layout.SIDECAR_SUFFIX)
                yield _Found(
                    path=shard / name,
                    tenant=tenant,
                    mtime=info.st_mtime,
                    length=info.st_size,
                    size=_disk(info.st_size) + (_disk(sidecar.st_size) if sidecar else 0),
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

    def _drop_unflushed(self, boot_id: str) -> None:
        """On the first open since the machine went down, remove what was put in the last
        minute before: its bytes may never have reached the disk."""
        marker = self._version / layout.BOOT_ID_FILE
        try:
            # A marker the crash damaged is one from another boot.
            last = marker.read_text(errors="replace")
        except FileNotFoundError:
            last = None
        except OSError as exc:
            logger.warning("The boot id could not be read, and is left as it is: %s", exc)
            return
        if last == boot_id:
            return
        if last is not None:
            newest = 0.0
            ahead = time.time() + _CLOCK_SLACK_SECONDS
            dropped: list[_Found] = []
            last_minute: list[tuple[float, _Found]] = []
            unlisted: list[OSError] = []
            for entry in sorted(self._walk(unlisted), key=lambda e: e.mtime, reverse=True):
                # No entry was put after its mtime, so the rest were all put earlier still.
                if entry.mtime < newest - _UNFLUSHED_SECONDS:
                    break
                created = _created_at(entry)
                if created > ahead:
                    dropped.append(entry)  # the clock was wrong: it may have been the last
                else:
                    newest = max(newest, created)
                    last_minute.append((created, entry))
            dropped += [e for created, e in last_minute if created >= newest - _UNFLUSHED_SECONDS]
            for entry in dropped:
                _remove(entry.path)
            logger.info("The machine restarted: dropped %d entries put just before", len(dropped))
            if unlisted:
                logger.warning("Not all was checked, so the next open does: %s", unlisted[0])
                return
        self._write_boot_id(boot_id)

    def _write_boot_id(self, boot_id: str) -> None:
        temp = self._version / f"{layout.BOOT_ID_FILE}.{secrets.token_hex(8)}{layout.TEMP_SUFFIX}"
        try:
            temp.write_text(boot_id)
            _set_mode(temp, self._mode & 0o666)
            os.replace(temp, self._version / layout.BOOT_ID_FILE)
        except OSError as exc:
            _unlink(temp)
            logger.warning("The boot id could not be recorded: %s", exc)

    # Counting

    @property
    def size_bytes(self) -> int:
        """The disk that the entries and sidecars take, as this instance knows it: whole
        blocks of 4 KiB, and other processes' puts since it last looked left out."""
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
            self._put_since_walk += size

    def _uncount(self, removed: int) -> None:
        with self._lock:
            # What is removed may be another process's, never counted here.
            self._size = max(0, self._size - removed)

    # Finding

    def _stem(self, key: Key) -> Path:
        return self.root / layout.entry_stem(key.tenant, key.hex())

    def _find(self, key: Key, *, use: bool = False) -> tuple[Path, int] | None:
        """The entry's file and size, if it is there and whole."""
        return self._look(key, _check_file, use)

    def _read(self, key: Key) -> bytes | None:
        return self._look(key, _read_whole, use=True)

    def _look[T](self, key: Key, read: Callable[[Path, str], T | None], use: bool) -> T | None:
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
                if use:
                    _record_use(path)
                return found
            self._drop_damaged(path)
        return None

    def _drop_damaged(self, path: Path) -> None:
        logger.warning("A damaged entry is removed: %s", path)
        self._uncount(_remove(path))


def _flush(path: Path) -> None:
    # A failure makes the put a miss, on a volume that cannot flush too: the one errno that
    # Windows documents, EBADF, does not tell that from a failing disk, whose damage nothing
    # would notice later.
    # Windows flushes only through a descriptor that may write, and put_file may have been
    # given a read-only file.
    _set_mode(path, 0o600)
    with open(path, "r+b") as file:
        os.fsync(file.fileno())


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


def _sidecar(path: Path) -> layout.Sidecar | None:
    """The sidecar of the entry at *path*, if there is a whole one."""
    try:
        data = _with_suffix(_stem_of(path), layout.SIDECAR_SUFFIX).read_bytes()
    except OSError:
        return None
    return layout.decode_sidecar(data)


def _sidecar_agrees(path: Path, size: int) -> bool:
    """Whether the entry has the size it was put with, which its sidecar, if any, holds."""
    sidecar = _sidecar(path)
    return sidecar is None or sidecar.size_bytes == size


def _created_at(entry: _Found) -> float:
    """When *entry* was put. Its mtime can only be later: a reader may move it on a hit."""
    sidecar = _sidecar(entry.path)
    return entry.mtime if sidecar is None else min(sidecar.created_at, entry.mtime)


def _used_since(entry: _Found) -> bool:
    """Whether a use was recorded since the walk, which on a large root takes seconds."""
    try:
        return entry.path.stat().st_mtime != entry.mtime
    except OSError:
        return False  # gone, most likely, which its removal finds out


def _record_use(path: Path) -> None:
    try:
        now = time.time()
        behind = now - path.stat().st_mtime
        if behind > _USE_RECORDED_SECONDS or (
            # The clock was ahead at the last use, which would have the entry evicted first.
            # If it was at the put as well, the mtime stays: what a restart drops counts on
            # one no earlier than that.
            behind < -_CLOCK_SLACK_SECONDS
            and (sidecar := _sidecar(path)) is not None
            and sidecar.created_at <= now
        ):
            os.utime(path)
    except OSError as exc:
        # Evicted since, or another user's: its order is then that of its put.
        logger.debug("The use of %s is not recorded: %s", path, exc)


def _set_mode(path: Path, mode: int) -> None:
    try:
        path.chmod(mode)
    except OSError as exc:
        # A filesystem with no modes. The root's own is what keeps others out.
        logger.debug("%s keeps the mode it was made with: %s", path, exc)


def _unlink(path: Path) -> bool:
    """Remove a file if that can be done now. Whether it was there and is gone."""
    try:
        path.unlink()
    except OSError:
        return False  # not there; or, on Windows, open in some process
    return True


def _remove(path: Path) -> int:
    """Remove an entry, then its sidecar. The disk that freed."""
    sidecar = _with_suffix(_stem_of(path), layout.SIDECAR_SUFFIX)
    freed = _size_of(path)
    if not _unlink(path):
        return 0
    beside = _size_of(sidecar)
    return freed + (beside if _unlink(sidecar) else 0)


def _size_of(path: Path) -> int:
    try:
        return _disk(path.stat().st_size)
    except OSError:
        return 0


def _disk(size: int) -> int:
    """What a file of *size* bytes takes, in whole blocks."""
    return max(1, -(-size // _BLOCK)) * _BLOCK


def _subdirectories(path: Path, name: re.Pattern[str], errors: list[OSError]) -> list[Path]:
    try:
        with os.scandir(path) as listing:
            return [
                Path(item.path)
                for item in listing
                if name.fullmatch(item.name) and item.is_dir(follow_symlinks=False)
            ]
    except FileNotFoundError:
        return []
    except OSError as exc:
        errors.append(exc)
        return []


_open_caches: weakref.WeakSet[Cache] = weakref.WeakSet()


def _start_in_child() -> None:
    for cache in list(_open_caches):
        cache._start()


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_start_in_child)
