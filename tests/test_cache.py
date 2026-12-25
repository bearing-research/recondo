from __future__ import annotations

import errno
import io
import json
import os
import shutil
import signal
import subprocess
import sys
import threading
import time
from collections.abc import Callable
from pathlib import Path

import pytest

import recondo.core
from recondo import Cache, Entry, EvictionReport, Stats

# What the smallest entry takes: a block for it, and one for its sidecar.
SMALL = 2 * 4096

posix = pytest.mark.skipif(os.name == "nt", reason="POSIX")


def age(cache: Cache, key, seconds: float) -> None:
    """Make the entry look put *seconds* ago."""
    path = cache.get_path(key)
    assert path is not None
    then = time.time() - seconds
    os.utime(path, (then, then))
    sidecar = path.with_name(path.name.partition(".")[0] + ".meta.json")
    body = json.loads(sidecar.read_text())
    body["created_at"] = path.stat().st_mtime
    sidecar.write_text(json.dumps(body))


def files(cache: Cache) -> set[str]:
    return {p.name for p in cache.root.rglob("*") if p.is_file() and p.name != "boot_id"}


# Reading and writing


def test_what_is_put_is_read(cache: Cache, key):
    assert cache.get_bytes(key("a")) is None
    assert not cache.contains(key("a"))
    cache.put_bytes(key("a"), b"hello")
    assert cache.get_bytes(key("a")) == b"hello"
    path = cache.get_path(key("a"))
    assert path is not None and path.read_bytes() == b"hello"
    assert cache.contains(key("a"))
    assert cache.get_bytes(key("b")) is None


def test_two_tenants_share_nothing(cache: Cache, key):
    cache.put_bytes(key("a", "acme"), b"theirs")
    assert cache.get_bytes(key("a", "other")) is None


def test_a_second_put_keeps_the_entry(cache: Cache, key):
    cache.put_bytes(key("a"), b"first")
    path = cache.get_path(key("a"))
    assert path is not None
    before = path.stat()
    called = []
    cache.put_stream(key("a"), called.append)
    after = path.stat()
    assert not called
    assert (before.st_ino, before.st_mtime_ns) == (after.st_ino, after.st_mtime_ns)


@pytest.mark.parametrize("read", [Cache.get_bytes, Cache.get_path])
def test_a_damaged_entry_is_a_miss_and_can_be_put_again(cache: Cache, key, caplog, read):
    cache.put_bytes(key("a"), b"hello")
    size = cache.size_bytes
    path = cache.get_path(key("a"))
    assert path is not None
    path.write_bytes(b"hell")
    assert read(cache, key("a")) is None
    assert not path.exists()
    assert "damaged" in caplog.text
    cache.put_bytes(key("a"), b"hello")
    assert cache.get_bytes(key("a")) == b"hello"
    assert abs(cache.size_bytes - size) < 10, "what was removed is no longer counted"


def test_an_entry_that_cannot_be_read_now_is_a_miss_and_is_kept(cache: Cache, key, monkeypatch):
    cache.put_bytes(key("a"), b"hello")

    def refuse(self):
        raise OSError(errno.EMFILE, "Too many open files")

    with monkeypatch.context() as patch:
        patch.setattr(Path, "read_bytes", refuse)
        assert cache.get_bytes(key("a")) is None
    assert cache.get_bytes(key("a")) == b"hello"


def test_a_partial_stream_is_refused(cache: Cache, key, tmp_path: Path):
    src = tmp_path / "src"
    src.write_bytes(b"not a stream")
    with pytest.raises(ValueError, match="IPC stream"):
        cache.put_bytes(key("a"), b"not a stream", kind="arrowstream")
    with pytest.raises(ValueError, match="IPC stream"):
        cache.put_file(key("a"), src, kind="arrowstream")
    assert src.exists()
    with pytest.raises(ValueError, match="kind is one of"):
        cache.put_bytes(key("a"), b"x", kind="../x")
    with pytest.raises(TypeError):
        cache.put_bytes(key("a"), b"x", attrs={"when": object()})  # ty: ignore[invalid-argument-type]
    assert files(cache) == set()


def test_put_file_takes_the_file(cache: Cache, key, tmp_path: Path):
    src = tmp_path / "src"
    src.write_bytes(b"hello")
    os.utime(src, (1, 1))
    cache.put_file(key("a"), src)
    assert not src.exists()
    path = cache.get_path(key("a"))
    assert path is not None and path.read_bytes() == b"hello"
    assert time.time() - path.stat().st_mtime < 60, "it is as old as its put, not its bytes"

    src.write_bytes(b"hello")
    cache.put_file(key("a"), src)
    assert not src.exists(), "handed over, though the entry was there"


def test_put_file_copies_from_another_filesystem(cache: Cache, key, tmp_path: Path, monkeypatch):
    src = tmp_path / "src"
    src.write_bytes(b"hello")
    replace = os.replace

    def across(a, b):
        if Path(a) == src:
            raise OSError(errno.EXDEV, "Invalid cross-device link")
        replace(a, b)

    monkeypatch.setattr(os, "replace", across)
    cache.put_file(key("a"), src)
    assert cache.get_bytes(key("a")) == b"hello"
    assert not src.exists()


def test_a_walk_during_put_file_leaves_an_old_file_alone(
    cache: Cache, key, tmp_path: Path, monkeypatch
):
    """Under its temp name it must not look like what a dead writer left."""
    src = tmp_path / "src"
    src.write_bytes(b"hello")
    os.utime(src, (1, 1))
    replace = os.replace

    def then_walk(a, b):
        replace(a, b)
        cache.evict()

    monkeypatch.setattr(os, "replace", then_walk)
    cache.put_file(key("a"), src)
    assert cache.get_bytes(key("a")) == b"hello"


def test_a_file_that_cannot_be_removed_is_copied(
    cache: Cache, key, tmp_path: Path, monkeypatch, caplog
):
    src = tmp_path / "src"
    src.write_bytes(b"hello")
    unlink, replace = Path.unlink, os.replace

    def refuse(self, missing_ok=False):
        if self == src:
            raise PermissionError(errno.EPERM, "Operation not permitted")
        unlink(self, missing_ok)

    def refuse_replace(a, b):
        if Path(a) == src:
            raise PermissionError(errno.EPERM, "Operation not permitted")
        replace(a, b)

    monkeypatch.setattr(Path, "unlink", refuse)
    monkeypatch.setattr(os, "replace", refuse_replace)
    cache.put_file(key("a"), src)
    assert cache.get_bytes(key("a")) == b"hello"
    assert src.exists()
    assert "could not be removed" in caplog.text


@posix
def test_put_file_refuses_a_link(cache: Cache, key, tmp_path: Path):
    (tmp_path / "real").write_bytes(b"hello")
    (tmp_path / "link").symlink_to(tmp_path / "real")
    with pytest.raises(ValueError, match="regular file"):
        cache.put_file(key("a"), tmp_path / "link")
    assert (tmp_path / "real").exists()


# A put that fails


def refuse_renames_onto(monkeypatch, suffix: str) -> None:
    replace = os.replace

    def full(a, b):
        if str(b).endswith(suffix):
            raise OSError(errno.ENOSPC, "No space left on device")
        replace(a, b)

    monkeypatch.setattr(os, "replace", full)


@pytest.mark.parametrize("suffix", [".bin", ".meta.json"])
def test_a_put_the_disk_refuses_is_a_miss(cache, key, tmp_path, monkeypatch, caplog, suffix):
    src = tmp_path / "src"
    src.write_bytes(b"hello")
    refuse_renames_onto(monkeypatch, suffix)
    cache.put_bytes(key("a"), b"hello")
    cache.put_file(key("a"), src)
    assert cache.get_or_compute(key("a"), lambda: b"hello") == b"hello"
    assert caplog.text.count("No space left") == 3
    assert files(cache) == set()
    assert src.read_bytes() == b"hello", "a file that was not stored is left where it was"
    assert cache.size_bytes == 0


@pytest.mark.skipif(not Path("/dev/full").exists(), reason="needs /dev/full")
def test_a_full_disk_is_a_miss_whatever_the_encoder_raises(cache, key, monkeypatch, caplog):
    file = recondo.core._File
    monkeypatch.setattr(recondo.core, "_File", lambda *_: file(Path("/dev/full"), "w", 2**30))

    def rust(file):
        try:
            file.write(b"x" * 2**20)
        except OSError as exc:
            raise RuntimeError("Io error") from exc

    cache.put_stream(key("a"), rust)
    cache.put_stream(key("a"), lambda file: file.write(b"held in the buffer until the close"))
    assert caplog.text.count("No space left") == 2


def test_what_the_caller_raises_is_the_callers(cache: Cache, key):
    def source_gone(file):
        file.write(b"some")
        raise FileNotFoundError("the lake")

    with pytest.raises(FileNotFoundError, match="the lake"):
        cache.put_stream(key("a"), source_gone)
    assert files(cache) == set()


def test_an_entry_over_the_cap_is_not_stored(tmp_path: Path, key, caplog):
    cap = 10 * 4096
    cache = Cache(tmp_path / "root", max_bytes=cap, watermark=1, grace_seconds=0)
    cache.put_bytes(key("small"), b"x")
    age(cache, key("small"), 10)
    large = b"x" * (cap - 4095)
    cache.put_bytes(key("large"), large)
    src = tmp_path / "src"
    src.write_bytes(large)
    cache.put_file(key("large"), src)
    assert src.exists()
    assert not cache.contains(key("large"))
    assert cache.contains(key("small")), "it did not push out what was there"
    assert caplog.text.count("larger than the whole cache") == 2

    written = []

    def endless(file):
        while sum(written) < 2**22:
            file.write(b"x" * 10_000)
            written.append(10_000)

    cache.put_stream(key("large"), endless)
    # What Python buffers has not reached the disk.
    assert sum(written) <= cap + io.DEFAULT_BUFFER_SIZE, "it was stopped, not refused at the end"
    cache.put_bytes(key("fits"), large[:-1])
    assert cache.contains(key("fits"))


class Killed(BaseException):
    pass


@pytest.mark.parametrize("after", [False, True])
@pytest.mark.parametrize("last", ["entry renamed", "sidecar written", "sidecar renamed"])
def test_a_writer_killed_at_any_step_leaves_a_whole_entry_or_none(
    tmp_path: Path, key, monkeypatch, last: str, after: bool
):
    cache = Cache(tmp_path / "root", max_bytes=2**20)
    steps = iter(["entry renamed", "sidecar written", "sidecar renamed"])

    def dying(real):
        def call(*args):
            step = next(steps)
            if step != last or after:
                real(*args)
            if step == last:
                raise Killed

        return call

    with monkeypatch.context() as patch:
        patch.setattr(os, "replace", dying(os.replace))
        patch.setattr(Path, "write_bytes", dying(Path.write_bytes))
        # The dead clean nothing up.
        patch.setattr(recondo.core, "_unlink", lambda path: False)
        with pytest.raises(Killed):
            cache.put_bytes(key("a"), b"hello")
    reopened = Cache(tmp_path / "root", max_bytes=2**20)
    there = last != "entry renamed" or after
    assert reopened.get_bytes(key("a")) == (b"hello" if there else None)
    reopened.put_bytes(key("a"), b"hello")
    assert reopened.get_bytes(key("a")) == b"hello"


# Two writers of one key


def test_the_later_of_two_writers_stands(cache: Cache, key):
    def write(file):
        cache.put_bytes(key("a"), b"hello")
        file.write(b"hello")

    cache.put_stream(key("a"), write)
    assert cache.get_bytes(key("a")) == b"hello"


def test_two_writers_and_a_reader_of_the_first(cache: Cache, key, caplog):
    """Windows does not replace the file the reader has open, and neither writer fails."""
    readers = []

    def write(file):
        cache.put_bytes(key("a"), b"hello")
        path = cache.get_path(key("a"))
        assert path is not None
        readers.append(open(path, "rb"))
        file.write(b"hello")

    cache.put_stream(key("a"), write)
    with readers[0] as reader:
        assert reader.read() == b"hello"
        assert cache.get_bytes(key("a")) == b"hello"
    assert not caplog.records
    assert len(files(cache)) == 2


def test_where_a_file_in_use_cannot_be_replaced_the_earlier_stands(
    cache: Cache, key, tmp_path, monkeypatch, caplog
):
    """Windows, when a reader has the first writer's entry open."""
    replace = os.replace

    def windows(a, b):
        if Path(b).exists():
            raise PermissionError(errno.EACCES, "Access is denied")
        replace(a, b)

    def write(file):
        cache.put_bytes(key("a"), b"hello")
        file.write(b"hello")

    monkeypatch.setattr(os, "replace", windows)
    cache.put_stream(key("a"), write)
    assert cache.get_bytes(key("a")) == b"hello"
    assert not caplog.records
    assert len(files(cache)) == 2
    assert cache.stats().bytes_written == 5, "counted once"


def test_a_damaged_entry_in_use_is_not_taken_for_a_stored_one(
    cache: Cache, key, tmp_path, monkeypatch, caplog
):
    """Windows, when a reader has it open: it can be neither removed nor replaced."""
    cache.put_bytes(key("a"), b"hello")
    entry = cache.get_path(key("a"))
    assert entry is not None
    entry.write_bytes(b"hell")
    src = tmp_path / "src"
    src.write_bytes(b"hello")
    unlink, replace = Path.unlink, os.replace

    def busy_unlink(self, missing_ok=False):
        if self == entry:
            raise PermissionError(errno.EACCES, "The process cannot access the file")
        unlink(self, missing_ok)

    def busy_replace(a, b):
        if Path(b) == entry:
            raise PermissionError(errno.EACCES, "Access is denied")
        replace(a, b)

    with monkeypatch.context() as patch:
        patch.setattr(Path, "unlink", busy_unlink)
        patch.setattr(os, "replace", busy_replace)
        cache.put_file(key("a"), src)
    assert src.read_bytes() == b"hello"
    assert "Not cached" in caplog.text


# One computation


def test_threads_share_one_computation(cache: Cache, key):
    computing, release = threading.Event(), threading.Event()
    calls, results = [], []

    def compute() -> bytes:
        calls.append(1)
        computing.set()
        assert release.wait(30)
        return b"hello"

    def ask():
        results.append(cache.get_or_compute(key("a"), compute))

    threads = [threading.Thread(target=ask) for _ in range(8)]
    for thread in threads:
        thread.start()
    assert computing.wait(30)
    while cache.stats().misses < 8:
        time.sleep(0.001)
    release.set()
    for thread in threads:
        thread.join()
    assert results == [b"hello"] * 8
    assert calls == [1]


def test_an_entry_stored_since_the_miss_is_not_computed(cache: Cache, key, monkeypatch):
    def missed(self, key):
        self.put_bytes(key, b"hello")

    monkeypatch.setattr(Cache, "get_bytes", missed)
    assert cache.get_or_compute(key("a"), lambda: pytest.fail("computed")) == b"hello"


@pytest.mark.skipif(not hasattr(os, "fork"), reason="needs fork")
@pytest.mark.filterwarnings("ignore:.*fork:DeprecationWarning")
def test_a_forked_child_does_not_wait_for_its_parents_threads(cache: Cache, key):
    computing, release = threading.Event(), threading.Event()

    def compute() -> bytes:
        computing.set()
        assert release.wait(30)
        return b"hello"

    thread = threading.Thread(target=cache.get_or_compute, args=(key("a"), compute))
    thread.start()
    assert computing.wait(30)
    with cache._lock, cache._evicting:
        child = os.fork()
        if child == 0:
            signal.alarm(10)  # kills it, should it wait
            same = cache.get_or_compute(key("a"), lambda: b"hello") == b"hello"
            cache.evict()
            os._exit(0 if same else 1)
        status = os.waitpid(child, 0)[1]
    release.set()
    thread.join()
    assert status == 0


def test_a_failure_is_its_own_threads_and_the_next_one_tries(cache: Cache, key):
    computing, release = threading.Event(), threading.Event()
    results: list[bytes] = []

    def fail() -> bytes:
        computing.set()
        assert release.wait(30)
        raise KeyError("the lake")

    def lead() -> None:
        with pytest.raises(KeyError, match="the lake"):
            cache.get_or_compute(key("a"), fail)

    def wait() -> None:
        results.append(cache.get_or_compute(key("a"), lambda: b"hello"))

    threads = [threading.Thread(target=lead)]
    threads[0].start()
    assert computing.wait(30)
    threads += [threading.Thread(target=wait) for _ in range(4)]
    for thread in threads[1:]:
        thread.start()
    while cache.stats().misses < 5:
        time.sleep(0.001)
    release.set()
    for thread in threads:
        thread.join()
    assert results == [b"hello"] * 4


def test_a_failed_computation_is_not_remembered(cache: Cache, key):
    def fail() -> bytes:
        raise KeyError("no")

    with pytest.raises(KeyError):
        cache.get_or_compute(key("a"), fail)
    assert cache.get_or_compute(key("a"), lambda: b"hello") == b"hello"


# Eviction


def test_the_oldest_go_first_down_to_the_watermark(tmp_path: Path, key):
    cache = Cache(tmp_path / "root", max_bytes=8 * SMALL, watermark=0.5)
    for i in range(8):
        cache.put_bytes(key(str(i)), b"x" * 1000)
        age(cache, key(str(i)), 1000 - i)
    assert cache.stats().evictions == 0
    assert cache.size_bytes == cache.max_bytes
    cache.put_bytes(key("8"), b"x" * 1000)
    kept = [i for i in range(9) if cache.contains(key(str(i)))]
    assert kept == [5, 6, 7, 8]
    assert cache.evict().size_bytes == cache.size_bytes == 4 * SMALL
    assert cache.stats().evictions == 5


USES = {
    "get_bytes": lambda cache, key: cache.get_bytes(key),
    "get_path": lambda cache, key: cache.get_path(key),
    "get_or_compute": lambda cache, key: cache.get_or_compute(key, lambda: b""),
    "put_bytes": lambda cache, key: cache.put_bytes(key, b"x"),
}


@pytest.mark.parametrize("use", USES.values(), ids=USES)
def test_a_used_entry_outlives_a_newer_one(tmp_path: Path, key, use):
    cache = Cache(tmp_path / "root", max_bytes=2**20)
    for name, seconds in (("used", 1000), ("newer", 900)):
        cache.put_bytes(key(name), b"x")
        age(cache, key(name), seconds)
    created = {e.path: e.created_at for e in cache.entries()}
    use(cache, key("used"))
    # Another process's eviction: the use is in the root, not in this instance.
    Cache(cache.root, max_bytes=2**20).evict(to_bytes=SMALL)
    assert cache.contains(key("used")) and not cache.contains(key("newer"))
    assert [e.created_at for e in cache.entries()] == [created[p] for p in created if p.exists()]


def test_asking_whether_an_entry_is_there_is_not_a_use(tmp_path: Path, key):
    cache = Cache(tmp_path / "root", max_bytes=2**20)
    for name, seconds in (("asked", 1000), ("newer", 900)):
        cache.put_bytes(key(name), b"x")
        age(cache, key(name), seconds)
    assert cache.contains(key("asked"))
    cache.evict(to_bytes=SMALL)
    assert not cache.contains(key("asked")) and cache.contains(key("newer"))


@pytest.mark.parametrize(
    ("seconds", "recorded"), [(30, False), (90, True), (-30, False), (-90, False)]
)
def test_a_use_is_recorded_once_a_minute(cache: Cache, key, seconds, recorded):
    """And never moves an mtime to before the put, when the clock was ahead at that."""
    cache.put_bytes(key("a"), b"x")
    age(cache, key("a"), seconds)
    path = cache.get_path(key("a"))
    assert path is not None
    assert (abs(time.time() - path.stat().st_mtime) < 10) == recorded


def test_a_use_after_a_clock_that_was_ahead_at_the_last_one(tmp_path: Path, key):
    cache = Cache(tmp_path / "root", max_bytes=2**20)
    for name in ("used", "other"):
        cache.put_bytes(key(name), b"x")
        age(cache, key(name), 1000)
    path = cache.get_path(key("used"))
    assert path is not None
    ahead = time.time() + 7200
    os.utime(path, (ahead, ahead))
    cache.get_path(key("used"))
    cache.evict(to_bytes=SMALL)
    assert cache.contains(key("used")) and not cache.contains(key("other"))


def test_an_entry_used_during_the_walk_stays(tmp_path: Path, key, monkeypatch):
    """The walk has the mtime from before the use."""
    cache = Cache(tmp_path / "root", max_bytes=2**20)
    for name in ("used", "other"):
        cache.put_bytes(key(name), b"x")
        age(cache, key(name), 1000)
    walk = Cache._walk

    def then_use(self, *args):
        yield from walk(self, *args)
        cache.get_path(key("used"))

    monkeypatch.setattr(Cache, "_walk", then_use)
    report = cache.evict(to_bytes=0)
    assert (report.evicted, report.size_bytes) == (1, SMALL)
    assert cache.contains(key("used")) and not cache.contains(key("other"))


def test_an_entry_used_late_in_a_long_walk_stays(tmp_path: Path, key, monkeypatch):
    cache = Cache(tmp_path / "root", max_bytes=2**20)
    for name in ("used", "other"):
        cache.put_bytes(key(name), b"x")
        age(cache, key(name), 1000)
    path = cache.get_path(key("used"))
    assert path is not None
    walk, now = Cache._walk, time.time

    def after_90_seconds(self, *args):
        monkeypatch.setattr(time, "time", lambda: now() + 90)
        os.utime(path, (time.time(), time.time()))
        return walk(self, *args)

    monkeypatch.setattr(Cache, "_walk", after_90_seconds)
    cache.evict(to_bytes=SMALL)
    assert cache.contains(key("used")) and not cache.contains(key("other"))


@pytest.mark.parametrize("sidecar", [None, b"{"])
def test_a_use_with_no_sidecar_to_say_when_the_put_was(cache: Cache, key, sidecar):
    cache.put_bytes(key("a"), b"hello")
    age(cache, key("a"), 1000)
    [path] = cache.root.rglob("*.bin")
    beside = path.with_suffix(".meta.json")
    if sidecar is None:
        beside.unlink()
    else:
        beside.write_bytes(sidecar)
    [before] = cache.entries()
    assert cache.get_bytes(key("a")) == b"hello"
    [after] = cache.entries()
    assert after.created_at == before.created_at < time.time() - 900


def test_a_use_that_may_not_be_recorded_is_a_hit(cache: Cache, key, monkeypatch):
    """On an entry that another user owns."""
    cache.put_bytes(key("a"), b"hello")
    age(cache, key("a"), 1000)

    def refuse(path):
        raise PermissionError(errno.EPERM, "Operation not permitted")

    monkeypatch.setattr(os, "utime", refuse)
    assert cache.get_bytes(key("a")) == b"hello"
    assert cache.get_path(key("a")) is not None


def test_pinned_and_new_entries_stay(tmp_path: Path, key):
    cache = Cache(tmp_path / "root", max_bytes=2**20)
    for name, seconds in (("pinned", 900), ("old", 800), ("new", 0)):
        cache.put_bytes(key(name), b"x" * 1000)
        path = cache.get_path(key(name))
        assert path is not None
        if name == "pinned":
            path.with_suffix(".pin").touch()
        age(cache, key(name), seconds)
    report = cache.evict(to_bytes=0)
    assert (report.evicted, cache.contains(key("old"))) == (1, False)
    assert cache.contains(key("pinned")) and cache.contains(key("new"))
    assert report.size_bytes == cache.size_bytes == 2 * SMALL


def test_an_eviction_under_a_reader(tmp_path: Path, key):
    """The reader keeps its bytes: the file goes and its data stays, or on Windows, where
    nothing removes a file Python has open, the entry does."""
    cache = Cache(tmp_path / "root", max_bytes=2**20, grace_seconds=0)
    cache.put_bytes(key("a"), b"hello")
    age(cache, key("a"), 10)
    path = cache.get_path(key("a"))
    assert path is not None
    with open(path, "rb") as reader:
        assert cache.evict(to_bytes=0).evicted == (os.name != "nt")
        assert cache.contains(key("a")) == (os.name == "nt")
        assert reader.read() == b"hello"
    cache.evict(to_bytes=0)
    assert files(cache) == set()


def test_an_entry_in_use_is_passed_over(tmp_path: Path, key, monkeypatch):
    """Windows, when a reader has it open."""
    cache = Cache(tmp_path / "root", max_bytes=2**20)
    cache.put_bytes(key("0"), b"x" * 1000)
    busy = cache.get_path(key("0"))
    for i in range(3):
        cache.put_bytes(key(str(i)), b"x" * 1000)
        age(cache, key(str(i)), 1000 - i)
    unlink = Path.unlink

    def windows(self, missing_ok=False):
        if self == busy:
            raise PermissionError(errno.EACCES, "The process cannot access the file")
        unlink(self, missing_ok)

    monkeypatch.setattr(Path, "unlink", windows)
    report = cache.evict(to_bytes=0)
    assert report.evicted == 2
    assert cache.get_bytes(key("0")) == b"x" * 1000
    assert report.size_bytes == Cache(cache.root, max_bytes=2**20).size_bytes
    assert not cache.delete(key("0"))
    cache.clear()
    assert cache.size_bytes == report.size_bytes


def test_a_burst_over_the_cap_does_not_walk_for_every_put(tmp_path: Path, key, monkeypatch):
    cache = Cache(tmp_path / "root", max_bytes=20 * SMALL)
    walks = []
    walk = Cache._walk
    monkeypatch.setattr(Cache, "_walk", lambda self, *args: walks.append(1) or walk(self, *args))
    for i in range(50):
        cache.put_bytes(key(str(i)), b"x" * 1000)
    # One for every tenth of the cap until it is full, and then none till they have aged.
    assert len(walks) <= 10
    assert all(cache.contains(key(str(i))) for i in range(50))


def test_a_full_filesystem_makes_room_for_the_next_put(tmp_path: Path, key, monkeypatch):
    """The cap is not reached: something else has the rest of the disk."""
    cache = Cache(tmp_path / "root", max_bytes=2**20, watermark=0.5)
    for i in range(4):
        cache.put_bytes(key(str(i)), b"x")
        age(cache, key(str(i)), 1000 - i)
    write = recondo.core._File.write

    def full(self, data):
        if cache.stats().evictions == 0:
            self.error = OSError(errno.ENOSPC, "No space left on device")
            raise self.error
        return write(self, data)

    monkeypatch.setattr(recondo.core._File, "write", full)
    cache.put_bytes(key("new"), b"x")
    assert not cache.contains(key("new"))
    assert [i for i in range(4) if cache.contains(key(str(i)))] == [2, 3]
    cache.put_bytes(key("new"), b"x")
    assert cache.contains(key("new"))
    assert cache.stats().evictions == 2, "once for the put that found no room"


def test_removing_what_others_put_does_not_lower_the_count(tmp_path: Path, key):
    ours = Cache(tmp_path / "root", max_bytes=10 * SMALL, grace_seconds=0)
    theirs = Cache(tmp_path / "root", max_bytes=2**30)
    for i in range(30):
        theirs.put_bytes(key(str(i)), b"x")
        assert ours.delete(key(str(i)))
    assert ours.size_bytes == 0
    for i in range(30):
        theirs.put_bytes(key(str(i)), b"x")
    ours.put_bytes(key("a"), b"x")
    ours.put_bytes(key("b"), b"x")
    assert ours.size_bytes <= 10 * SMALL, "it has seen what they put"


def test_an_entry_from_a_clock_that_was_ahead_goes_first(tmp_path: Path, key):
    cache = Cache(tmp_path / "root", max_bytes=2**20)
    for name, seconds in (("ahead", -86400), ("old", 1000)):
        cache.put_bytes(key(name), b"x")
        age(cache, key(name), seconds)
    cache.evict(to_bytes=SMALL)
    assert not cache.contains(key("ahead")) and cache.contains(key("old"))


def test_a_new_instance_counts_what_is_there(cache: Cache, key):
    cache.put_bytes(key("a"), b"x" * 1000, attrs={"table": "events"})
    assert Cache(cache.root, max_bytes=2**20).size_bytes == cache.size_bytes > 1000


def test_what_dead_writers_left_is_removed(cache: Cache, key):
    cache.put_bytes(key("a"), b"hello")
    path = cache.get_path(key("a"))
    assert path is not None
    names = [path.stem + ".00.tmp", "ab" * 32 + ".meta.json"]
    for name in names:
        (path.parent / name).write_bytes(b"{}")
    cache.evict()
    assert set(names) < files(cache), "they may be a live writer's"
    for name in names:
        os.utime(path.parent / name, (1, 1))
    cache.evict()
    assert files(cache) == {path.name, path.stem + ".meta.json"}


def test_delete_and_clear(cache: Cache, key):
    for name in "abc":
        cache.put_bytes(key(name), b"hello")
    assert cache.delete(key("a"))
    assert not cache.delete(key("a"))
    assert not cache.contains(key("a")) and cache.contains(key("b"))
    path = cache.get_path(key("b"))
    assert path is not None
    path.with_suffix(".pin").touch()
    assert cache.clear() == 0
    assert files(cache) == set()
    assert cache.size_bytes == 0


def test_clear_says_how_many_it_could_not_remove(cache: Cache, key, monkeypatch):
    for name in "abc":
        cache.put_bytes(key(name), b"hello")
    in_use = cache.get_path(key("b"))
    unlink = Path.unlink

    def refuse(self, missing_ok=False):
        if self == in_use:
            raise PermissionError(errno.EACCES, "in use")
        unlink(self, missing_ok)

    monkeypatch.setattr(Path, "unlink", refuse)
    assert cache.clear() == 1
    assert cache.contains(key("b")) and not cache.contains(key("a"))


@pytest.fixture
def unlistable(monkeypatch) -> Callable[[Path | None], None]:
    """Makes one directory refuse to be listed, as each does when descriptors run out."""
    scandir = os.scandir
    refused: list[Path | None] = [None]

    def refusing(path: Path):
        if path == refused[0]:
            raise OSError(errno.EMFILE, "too many open files")
        return scandir(path)

    monkeypatch.setattr(os, "scandir", refusing)

    def refuse(path: Path | None) -> None:
        refused[0] = path

    return refuse


@pytest.mark.parametrize("level", range(4))
def test_clear_raises_when_it_could_not_look(cache: Cache, key, unlistable, level):
    cache.put_bytes(key("a", "acme"), b"hello")
    cache.put_bytes(key("b", "other"), b"hello")
    path = cache.get_path(key("a", "acme"))
    assert path is not None
    size = cache.size_bytes
    unlistable(path.parents[level])
    with pytest.raises(OSError, match="too many open files"):
        cache.clear()
    assert cache.contains(key("a", "acme"))
    assert cache.contains(key("b", "other")) == (level == 3), "the rest is removed"
    assert cache.size_bytes == size, "never less than there is"
    unlistable(None)
    assert cache.clear() == 0
    assert not cache.contains(key("a", "acme")) and cache.size_bytes == 0


def test_stats_are_per_tenant(cache: Cache, key):
    cache.put_bytes(key("a", "acme"), b"hello")
    cache.get_bytes(key("a", "acme"))
    cache.get_path(key("a", "acme"))
    cache.get_bytes(key("a", "other"))
    assert cache.stats("acme") == Stats(hits=2, bytes_served=10, bytes_written=5)
    assert cache.stats("other") == Stats(misses=1)
    assert cache.stats() == Stats(hits=2, misses=1, bytes_served=10, bytes_written=5)
    assert cache.stats("nobody") == Stats()


# Reporting


def test_entries_lists_what_every_tenant_and_process_put(cache: Cache, key):
    assert list(cache.entries()) == []
    cache.put_bytes(key("a"), b"hello", attrs={"table": "events", "row_group": 3})
    Cache(cache.root, max_bytes=2**20).put_bytes(key("b", "other"), b"hi")
    listed = {entry.path: entry for entry in cache.entries()}
    a, b = cache.get_path(key("a")), cache.get_path(key("b", "other"))
    assert a is not None and b is not None
    assert listed.keys() == {a, b}
    assert listed[a] == Entry(a, 5, a.stat().st_mtime, {"table": "events", "row_group": 3})
    assert (listed[b].size_bytes, listed[b].attrs) == (2, {})
    assert a.stem == key("a").hex()


@pytest.mark.parametrize("sidecar", [None, b"{", b'{"size_bytes": 5, "created_at": 1, "attrs": 3}'])
def test_an_entry_with_a_bad_sidecar_is_listed_without_attrs(cache: Cache, key, sidecar):
    cache.put_bytes(key("a"), b"hello", attrs={"table": "events"})
    path = cache.get_path(key("a"))
    assert path is not None
    path.with_suffix(".meta.json").unlink()
    if sidecar is not None:
        path.with_suffix(".meta.json").write_bytes(sidecar)
    [entry] = cache.entries()
    assert (entry.path, entry.size_bytes, entry.attrs) == (path, 5, {})


def test_every_eviction_is_reported(tmp_path: Path, key):
    reports: list[EvictionReport] = []

    def on_evict(report: EvictionReport) -> None:
        reports.append(report)
        cache.evict()  # it may use the cache

    cache = Cache(tmp_path / "root", max_bytes=4 * SMALL, watermark=0.5, on_evict=on_evict)
    for i in range(4):
        cache.put_bytes(key(str(i)), b"x")
        age(cache, key(str(i)), 1000 - i)
    assert reports == [], "nothing was removed"
    cache.put_bytes(key("4"), b"x")
    assert reports == [EvictionReport(3, 3 * SMALL, 2 * SMALL)]
    cache.evict(to_bytes=0)
    assert reports[1:] == [EvictionReport(1, SMALL, SMALL)], "the last is too new"


def test_an_entry_another_process_evicted_is_not_reported(tmp_path: Path, key, monkeypatch):
    reports: list[EvictionReport] = []
    cache = Cache(tmp_path / "root", max_bytes=2**20, on_evict=reports.append)
    for name in ("a", "b"):
        cache.put_bytes(key(name), b"x")
        age(cache, key(name), 1000)
    remove = recondo.core._remove

    def another_first(path: Path) -> int:
        remove(path)
        return remove(path)

    monkeypatch.setattr(recondo.core, "_remove", another_first)
    assert cache.evict(to_bytes=0) == EvictionReport(0, 0, 0)
    assert reports == []


def test_room_another_process_made_does_not_stop_the_next_eviction(
    tmp_path: Path, key, monkeypatch
):
    cache = Cache(tmp_path / "root", max_bytes=2**20, watermark=0.5)
    for i in range(4):
        cache.put_bytes(key(str(i)), b"x")
        age(cache, key(str(i)), 1000 - i)

    def full(self, data):
        self.error = OSError(errno.ENOSPC, "No space left on device")
        raise self.error

    monkeypatch.setattr(recondo.core._File, "write", full)
    remove = recondo.core._remove

    def another_first(path: Path) -> int:
        remove(path)
        return remove(path)

    with monkeypatch.context() as patch:
        patch.setattr(recondo.core, "_remove", another_first)
        cache.put_bytes(key("new"), b"x")
    assert [i for i in range(4) if cache.contains(key(str(i)))] == [2, 3]
    cache.put_bytes(key("new"), b"x")
    assert [i for i in range(4) if cache.contains(key(str(i)))] == [3]


def test_what_on_evict_raises_comes_after_the_put(tmp_path: Path, key, monkeypatch):
    def on_evict(report: EvictionReport) -> None:
        raise RuntimeError("the metrics are down")

    cache = Cache(tmp_path / "root", max_bytes=2 * SMALL, watermark=0.5, on_evict=on_evict)
    for name in ("a", "b"):
        cache.put_bytes(key(name), b"x")
        age(cache, key(name), 1000)
    src = tmp_path / "src"
    src.write_bytes(b"hello")
    replace = os.replace

    def across(a, b):
        if Path(a) == src:
            raise OSError(errno.EXDEV, "Invalid cross-device link")
        replace(a, b)

    monkeypatch.setattr(os, "replace", across)
    with pytest.raises(RuntimeError, match="metrics"):
        cache.put_file(key("c"), src)
    assert cache.get_bytes(key("c")) == b"hello"
    assert not src.exists()


# The machine going down


@pytest.fixture
def boot(monkeypatch) -> Callable[[str | None], None]:
    def set_boot_id(boot_id: str | None) -> None:
        monkeypatch.setattr(recondo.core, "current_boot_id", lambda: boot_id)

    set_boot_id("first")
    return set_boot_id


def test_a_restart_drops_the_last_minute_before_it(tmp_path: Path, key, boot):
    root = tmp_path / "root"
    cache = Cache(root, max_bytes=2**20)
    # The machine was down for a day: the minute is the last one it wrote in.
    day = 86400
    for name, seconds in (("newest", day), ("recent", day + 59), ("flushed", day + 61)):
        cache.put_bytes(key(name), b"hello")
        age(cache, key(name), seconds)
    # Read since, so its mtime is the newest of all, but its bytes were flushed long ago.
    cache.put_bytes(key("read"), b"hello")
    age(cache, key("read"), day + 1000)
    path = cache.get_path(key("read"))
    assert path is not None
    os.utime(path)

    assert Cache(root, max_bytes=2**20).contains(key("newest")), "no restart, nothing dropped"
    boot("second")
    names = ["newest", "recent", "flushed", "read"]
    reopened = Cache(root, max_bytes=2**20)
    assert [n for n in names if reopened.contains(key(n))] == ["flushed", "read"]
    assert reopened.size_bytes == Cache(root, max_bytes=2**20).size_bytes
    assert [n for n in names if reopened.contains(key(n))] == ["flushed", "read"], "only once"


@pytest.mark.parametrize("marker", [b"\xff\xfe\x80", b"", b"\0" * 36])
def test_a_marker_the_crash_damaged_is_from_another_boot(tmp_path: Path, key, boot, marker):
    root = tmp_path / "root"
    Cache(root, max_bytes=2**20).put_bytes(key("a"), b"hello")
    (root / "v1" / "boot_id").write_bytes(marker)
    assert not Cache(root, max_bytes=2**20).contains(key("a"))
    assert (root / "v1" / "boot_id").read_text() == "first"


def test_a_marker_that_cannot_be_read_now_is_kept_for_the_next_open(
    tmp_path: Path, key, boot, monkeypatch, caplog
):
    root = tmp_path / "root"
    Cache(root, max_bytes=2**20).put_bytes(key("a"), b"hello")
    boot("second")

    def refuse(self, *args, **kwargs):
        raise OSError(errno.EMFILE, "Too many open files")

    with monkeypatch.context() as patch:
        patch.setattr(Path, "read_text", refuse)
        Cache(root, max_bytes=2**20)
    assert "could not be read" in caplog.text
    assert not Cache(root, max_bytes=2**20).contains(key("a"))


def test_a_restart_after_the_clock_was_ahead(tmp_path: Path, key, boot):
    """Its times say nothing of when the last minute was, and hide nothing of it."""
    root = tmp_path / "root"
    cache = Cache(root, max_bytes=2**20)
    for name, seconds in (("ahead", -86400), ("last", 1000), ("flushed", 1100)):
        cache.put_bytes(key(name), b"hello")
        age(cache, key(name), seconds)
    boot("second")
    reopened = Cache(root, max_bytes=2**20)
    kept = [n for n in ("ahead", "last", "flushed") if reopened.contains(key(n))]
    assert kept == ["flushed"]


def test_a_restart_after_a_clock_that_was_ahead_and_a_use(tmp_path: Path, key, boot, monkeypatch):
    """Both were put just before it, one of them read after the clock was put right."""
    root = tmp_path / "root"
    cache = Cache(root, max_bytes=2**20)
    for name in ("unread", "read"):
        cache.put_bytes(key(name), b"hello")
        age(cache, key(name), -600)
    assert cache.get_bytes(key("read")) == b"hello"
    boot("second")
    now = time.time()
    monkeypatch.setattr(time, "time", lambda: now + 3600)
    reopened = Cache(root, max_bytes=2**20)
    assert not reopened.contains(key("unread")) and not reopened.contains(key("read"))


def test_a_restart_goes_by_the_mtime_without_a_sidecar(tmp_path: Path, key, boot):
    root = tmp_path / "root"
    cache = Cache(root, max_bytes=2**20)
    cache.put_bytes(key("a"), b"hello")
    path = cache.get_path(key("a"))
    assert path is not None
    path.with_suffix(".meta.json").write_bytes(b"\0" * 20)
    boot("second")
    assert not Cache(root, max_bytes=2**20).contains(key("a"))


def test_a_root_that_was_emptied_still_notices_a_restart(tmp_path: Path, key, boot):
    root = tmp_path / "root"
    cache = Cache(root, max_bytes=2**20)
    shutil.rmtree(root / "v1")
    cache.put_bytes(key("a"), b"hello")
    assert cache.contains(key("a"))
    boot("second")
    assert not Cache(root, max_bytes=2**20).contains(key("a"))


def test_a_restart_is_looked_at_again_when_a_directory_could_not_be_listed(
    tmp_path: Path, key, boot, unlistable
):
    root = tmp_path / "root"
    cache = Cache(root, max_bytes=2**20)
    cache.put_bytes(key("a"), b"hello")
    path = cache.get_path(key("a"))
    assert path is not None
    boot("second")
    unlistable(path.parent)
    assert Cache(root, max_bytes=2**20).contains(key("a"))
    unlistable(None)
    assert not Cache(root, max_bytes=2**20).contains(key("a"))


def test_only_a_platform_with_no_boot_id_flushes(tmp_path: Path, key, boot, monkeypatch):
    placed_before: list[bool] = []
    fsync = os.fsync

    def recording(fd: int) -> None:
        fsync(fd)
        placed_before.append(cache.contains(key("b")))

    monkeypatch.setattr(os, "fsync", recording)
    cache = Cache(tmp_path / "root", max_bytes=2**20)
    cache.put_bytes(key("a"), b"hello")
    assert placed_before == []

    boot(None)
    cache = Cache(tmp_path / "root", max_bytes=2**20)
    assert cache.contains(key("a")), "nothing says that the machine went down"
    cache.put_bytes(key("b"), b"hello")
    assert placed_before == [False]


def test_a_read_only_file_is_flushed_too(tmp_path: Path, key, boot):
    boot(None)
    cache = Cache(tmp_path / "root", max_bytes=2**20)
    src = tmp_path / "src"
    src.write_bytes(b"hello")
    src.chmod(0o444)
    cache.put_file(key("a"), src)
    assert cache.contains(key("a"))


def test_what_could_not_be_flushed_is_not_cached(tmp_path: Path, key, boot, monkeypatch):
    boot(None)
    cache = Cache(tmp_path / "root", max_bytes=2**20)

    def refuse(fd: int) -> None:
        raise OSError(errno.EBADF, "bad file descriptor")

    monkeypatch.setattr(os, "fsync", refuse)
    cache.put_bytes(key("a"), b"hello")
    assert not cache.contains(key("a"))


@pytest.mark.skipif(os.name != "nt", reason="Windows")
def test_a_folder_with_the_read_only_attribute_is_a_root(tmp_path: Path, key):
    root = tmp_path / "root"
    root.mkdir()
    root.chmod(0o555)
    cache = Cache(root, max_bytes=2**20)
    cache.put_bytes(key("a"), b"hello")
    assert cache.contains(key("a"))
    assert cache.delete(key("a"))
    root.chmod(0o777)


@pytest.mark.skipif(sys.platform not in ("linux", "darwin"), reason="no boot id to read")
def test_the_boot_id_is_the_machines():
    from recondo.boot import current_boot_id

    here = current_boot_id()
    there = subprocess.check_output(
        [sys.executable, "-c", "from recondo.boot import current_boot_id as b; print(b())"],
        text=True,
    ).strip()
    assert here is not None and len(here) == 36
    assert here == there


# The root


@posix
def test_the_root_is_private_and_an_existing_one_is_left_alone(tmp_path: Path):
    Cache(tmp_path / "new", max_bytes=SMALL)
    assert (tmp_path / "new").stat().st_mode & 0o777 == 0o700
    (tmp_path / "shared").mkdir(mode=0o755)
    Cache(tmp_path / "shared", max_bytes=SMALL)
    assert (tmp_path / "shared").stat().st_mode & 0o777 == 0o755


@posix
@pytest.mark.parametrize(("mode", "umask"), [(0o770, 0o077), (0o750, 0o022), (0o700, 0o000)])
def test_what_is_in_a_root_is_as_open_as_it_is(tmp_path: Path, key, mode: int, umask: int):
    before = os.umask(umask)
    try:
        cache = Cache(tmp_path / "root", max_bytes=2**20, mode=mode)
        cache.put_bytes(key("a"), b"hello")
        src = tmp_path / "src"
        src.write_bytes(b"hello")
        src.chmod(0o600)
        cache.put_file(key("b"), src)
    finally:
        os.umask(before)
    for path in [cache.root, *cache.root.rglob("*")]:
        expected = mode if path.is_dir() else mode & 0o666
        assert path.stat().st_mode & 0o777 == expected, path


def test_a_root_that_was_removed_is_not_made_again(cache: Cache, key, caplog):
    """It would have neither the mode nor the owner that were checked."""
    shutil.rmtree(cache.root)
    cache.put_bytes(key("a"), b"hello")
    assert not cache.root.exists()
    assert "Not cached" in caplog.text


def test_a_root_its_reader_may_not_write_to_is_empty_until_its_owner_opens_it(
    tmp_path: Path, key, monkeypatch
):
    root = tmp_path / "root"
    root.mkdir()

    def refuse(self, *args, **kwargs):
        raise FileExistsError if self.exists() else PermissionError(errno.EACCES, "denied")

    with monkeypatch.context() as patch:
        patch.setattr(Path, "mkdir", refuse)
        reader = Cache(root, max_bytes=2**20)
    assert reader.get_bytes(key("a")) is None
    Cache(root, max_bytes=2**20).put_bytes(key("a"), b"hello")
    assert reader.get_bytes(key("a")) == b"hello"


@pytest.mark.parametrize("bad", [{"max_bytes": 8191}, {"max_bytes": 2**20, "watermark": 0}])
def test_a_cache_that_could_hold_nothing_is_refused(tmp_path: Path, bad: dict):
    with pytest.raises(ValueError):
        Cache(tmp_path, **bad)
