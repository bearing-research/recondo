"""Processes on one root, with no lock between them, evicting under one another."""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
import textwrap
import time
from collections.abc import Callable, Generator
from pathlib import Path

import pytest

from recondo import Cache

# Every process runs this first. A key's table is a function of its number.
COMMON = """
import hashlib, os, random, sys, time
from dataclasses import dataclass
import pyarrow as pa
from recondo import Cache
from recondo.arrow import get_table, put_arrow

@dataclass(frozen=True)
class Number:
    n: int
    tenant: str = "acme"
    def hex(self):
        return hashlib.sha256(str(self.n).encode()).hexdigest()

ROWS = 5_000

def table(n):
    return pa.table({"x": pa.array(range(n, n + ROWS), pa.int64())})

def number_as(kind, n):
    # The two kinds are different content, so they are different keys.
    return Number(n if kind == "arrow" else -1 - n)

root = sys.argv[1]
"""

WORKER = """
seconds, seed = float(sys.argv[2]), int(sys.argv[3])
rng = random.Random(seed)
KEYS = 12
cache = Cache(root, max_bytes=6 * 8 * ROWS, watermark=0.5, grace_seconds=0)
held = []
until = time.monotonic() + seconds
while time.monotonic() < until:
    n = rng.randrange(KEYS)
    found = get_table(cache, number_as("arrow", n))
    if found is None:
        put_arrow(cache, number_as("arrow", n), table(n))
    else:
        held = held[-3:] + [(n, found)]
    for m, mapped in held:  # an eviction since must not have touched it
        assert mapped.equals(table(m)), m
    want = str(n).encode() * 10_000
    assert cache.get_or_compute(number_as("bytes", n), lambda: want) == want
    if rng.random() < 0.02:
        cache.delete(number_as("arrow", rng.randrange(KEYS)))
stats = cache.stats()
assert stats.hits and stats.misses
print(stats.evictions)
"""


type Start = Callable[..., subprocess.Popen[str]]


@pytest.fixture
def start() -> Generator[Start]:
    """Runs code in a new process, which does not outlive the test."""
    started: list[subprocess.Popen[str]] = []

    def run(code: str, *args: object) -> subprocess.Popen[str]:
        code = COMMON + textwrap.dedent(code)
        process = subprocess.Popen(
            [sys.executable, "-W", "error", "-c", code, *map(str, args)],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            text=True,
        )
        started.append(process)
        return process

    yield run
    for process in started:
        with process:
            process.kill()


@pytest.fixture(params=["disk", "memory"])
def root(request, tmp_path: Path) -> Generator[Path]:
    if request.param == "disk":
        yield tmp_path / "root"
        return
    if not Path("/dev/shm").is_dir():
        pytest.skip("no /dev/shm")
    path = Path("/dev/shm") / f"recondo-processes-{os.getpid()}"
    yield path
    shutil.rmtree(path, ignore_errors=True)


def test_every_read_is_whole_while_others_write_and_evict(root: Path, start: Start, caplog):
    workers = [start(WORKER, root, 3, seed) for seed in range(4)]
    outputs = [worker.communicate(timeout=60)[0] for worker in workers]
    assert [worker.returncode for worker in workers] == [0] * 4
    assert sum(map(int, outputs)) > 0, "nothing was evicted, so nothing was tested"

    assert not list(root.rglob("*.tmp"))
    cache = Cache(root, max_bytes=2**30)
    entries = [p for p in root.rglob("*") if p.suffix in (".arrowstream", ".bin")]
    assert entries
    assert cache.size_bytes == sum(
        -(-p.stat().st_size // 4096) * 4096
        for entry in entries
        for p in (entry, entry.with_suffix(".meta.json"))
        if p.exists()
    )
    assert not caplog.records


def test_one_process_maps_what_another_put(root: Path, start: Start):
    """The table's bytes are read where they are: the reader allocates none for them."""
    writer = start("put_arrow(Cache(root, max_bytes=2**30), Number(7), table(7))", root)
    writer.communicate(timeout=60)
    assert writer.returncode == 0
    reader = start(
        """
        before = pa.total_allocated_bytes()
        found = get_table(Cache(root, max_bytes=2**30), Number(7))
        assert pa.total_allocated_bytes() == before
        assert found.equals(table(7))
        """,
        root,
    )
    reader.communicate(timeout=60)
    assert reader.returncode == 0


def test_an_eviction_leaves_other_processes_mappings_good(root: Path, start: Start):
    reader = start(
        """
        put_arrow(Cache(root, max_bytes=2**30), Number(7), table(7))
        found = get_table(Cache(root, max_bytes=2**30), Number(7))
        print("mapped", flush=True)
        sys.stdin.readline()
        assert found.equals(table(7))
        """,
        root,
    )
    assert reader.stdout is not None
    assert reader.stdout.readline() == "mapped\n"
    cache = Cache(root, max_bytes=2**30, grace_seconds=0)
    time.sleep(0.05)
    assert cache.evict(to_bytes=0).evicted == 1
    reader.communicate("\n", timeout=60)
    assert reader.returncode == 0


def test_many_processes_pass_the_cap_by_little(root: Path, start: Start):
    """None of them puts as much as the cap, so none would see the others by itself."""
    cap = 100 * 8192
    code = """
    cache = Cache(root, max_bytes=int(sys.argv[2]), grace_seconds=0)
    print("open", flush=True)
    sys.stdin.readline()
    for i in range(90):
        cache.put_bytes(Number(int(sys.argv[3]) + i), b"hello")
    """
    workers = [start(code, root, cap, 1000 * n) for n in range(4)]
    for worker in workers:
        assert worker.stdout is not None
        assert worker.stdout.readline() == "open\n"
    for worker in workers:
        worker.communicate("\n", timeout=60)
        assert worker.returncode == 0
    assert Cache(root, max_bytes=cap).size_bytes <= cap * 1.5


def test_a_writer_killed_midway_is_not_seen(root: Path, start: Start):
    writer = start(
        """
        def stall(file):
            file.write(b"x" * 1000)
            print("writing", flush=True)
            time.sleep(60)
        Cache(root, max_bytes=2**30).put_stream(Number(7), stall)
        """,
        root,
    )
    assert writer.stdout is not None
    assert writer.stdout.readline() == "writing\n"
    writer.kill()
    writer.communicate()
    cache = Cache(root, max_bytes=2**30)
    assert cache.size_bytes == 0
    assert len(list(root.rglob("*.tmp"))) == 1, "left for the walk that finds it an hour old"
