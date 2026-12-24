"""Run against an installed distribution, never the checkout: release.yml's smoke test."""

import hashlib
import tempfile
from dataclasses import dataclass
from pathlib import Path

import pyarrow as pa

import recondo
from recondo.arrow import get_table, put_arrow

assert "site-packages" in Path(recondo.__file__).parts, f"not installed: {recondo.__file__}"


@dataclass(frozen=True)
class Key:
    name: str
    tenant: str = "smoke"

    def hex(self) -> str:
        return hashlib.sha256(self.name.encode()).hexdigest()


with tempfile.TemporaryDirectory() as root:
    cache = recondo.Cache(root, max_bytes=2**20)
    table = pa.table({"x": [1, 2, 3]})
    put_arrow(cache, Key("a"), table)
    read = get_table(cache, Key("a"))
    assert table.equals(read), read
    # Unmapped, or Windows will not remove the directory.
    del read
print(f"recondo stores and maps a table, from {recondo.__file__}")
