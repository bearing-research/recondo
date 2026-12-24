from __future__ import annotations

import hashlib
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

import pytest

from recondo import Cache


@dataclass(frozen=True)
class Name:
    """A key made of a name, as a caller would hash its own."""

    name: str
    tenant: str = "acme"

    def hex(self) -> str:
        return hashlib.sha256(f"{self.tenant}|{self.name}".encode()).hexdigest()


@pytest.fixture
def key() -> Callable[..., Name]:
    return Name


@pytest.fixture
def cache(tmp_path: Path) -> Cache:
    return Cache(tmp_path / "root", max_bytes=2**30)
