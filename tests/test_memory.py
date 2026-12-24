from __future__ import annotations

import os
import shutil
from collections.abc import Generator
from pathlib import Path

import pytest

import recondo.memory
from recondo import Cache, shared_memory_root

posix = pytest.mark.skipif(os.name == "nt", reason="POSIX")


@pytest.fixture
def shm(tmp_path: Path, monkeypatch) -> Path:
    monkeypatch.setattr(recondo.memory, "_SHM", tmp_path)
    return tmp_path


@pytest.fixture
def real_name() -> Generator[str]:
    name = f"recondo-test-{os.getpid()}"
    yield name
    shutil.rmtree(Path("/dev/shm") / name, ignore_errors=True)


@pytest.mark.skipif(not Path("/dev/shm").is_dir(), reason="no /dev/shm")
def test_it_is_in_shared_memory(key, real_name: str):
    root = shared_memory_root(real_name, max_bytes=2**20)
    assert root == Path("/dev/shm") / real_name
    Cache(root, max_bytes=2**20).put_bytes(key("a"), b"hello")
    again = Cache(shared_memory_root(real_name, max_bytes=2**20), max_bytes=2**20)
    assert again.get_bytes(key("a")) == b"hello"


@posix
def test_it_is_private(shm: Path):
    assert shared_memory_root("app", max_bytes=1).stat().st_mode & 0o777 == 0o700


@posix
def test_the_mode_asked_for_is_the_mode_whatever_the_umask(shm: Path):
    before = os.umask(0o077)
    try:
        root = shared_memory_root("app", max_bytes=1, mode=0o770)
    finally:
        os.umask(before)
    assert root.stat().st_mode & 0o777 == 0o770


@posix
def test_one_open_to_others_is_refused_unless_asked_for(shm: Path):
    (shm / "app").mkdir()
    (shm / "app").chmod(0o750)
    with pytest.raises(PermissionError, match="open wider than 700, by 50"):
        shared_memory_root("app", max_bytes=1)
    assert shared_memory_root("app", max_bytes=1, mode=0o750) == shm / "app"


@posix
def test_a_link_or_a_file_is_refused(shm: Path, tmp_path_factory):
    (shm / "link").symlink_to(tmp_path_factory.mktemp("elsewhere"))
    (shm / "file").touch()
    for name in ("link", "file"):
        with pytest.raises(PermissionError, match="not a directory"):
            shared_memory_root(name, max_bytes=1)


@posix
def test_another_users_is_refused_unless_named(shm: Path, monkeypatch):
    me = os.geteuid()
    shared_memory_root("app", max_bytes=1)
    monkeypatch.setattr(os, "geteuid", lambda: me + 1)
    with pytest.raises(PermissionError, match=f"belongs to user {me}, not {me + 1}"):
        shared_memory_root("app", max_bytes=1)
    assert shared_memory_root("app", max_bytes=1, owner=me) == shm / "app"
    with pytest.raises(FileNotFoundError):
        shared_memory_root("theirs", max_bytes=1, owner=me)
    assert not (shm / "theirs").exists()


def test_a_budget_the_memory_cannot_hold_is_refused(shm: Path):
    with pytest.raises(ValueError, match="--shm-size"):
        shared_memory_root("app", max_bytes=2**70)
    assert not (shm / "app").exists()


@pytest.mark.parametrize("name", ["", ".", "..", "a/b", "/a", ".hidden", "a\n"])
def test_a_name_is_one_directory(shm: Path, name: str):
    with pytest.raises(ValueError, match="not a directory name"):
        shared_memory_root(name, max_bytes=1)


def test_without_shared_memory_it_is_a_temporary_directory(tmp_path: Path, monkeypatch):
    monkeypatch.setattr(recondo.memory, "_SHM", tmp_path / "none")
    monkeypatch.setattr(recondo.memory.tempfile, "gettempdir", lambda: str(tmp_path))
    assert shared_memory_root("app", max_bytes=1) == tmp_path / "app"
