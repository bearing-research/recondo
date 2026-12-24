"""``fixtures/layout-v1.json``: what any implementation of the layout must reproduce."""

from __future__ import annotations

import base64
import json
from dataclasses import dataclass
from pathlib import Path

import pytest

from recondo import Cache, layout

FIXTURES = json.loads(
    (Path(__file__).parent.parent / "fixtures" / "layout-v1.json").read_text("utf-8")
)


@dataclass(frozen=True)
class Given:
    tenant: str
    key: str

    def hex(self) -> str:
        return self.key


@pytest.mark.parametrize("case", FIXTURES["paths"], ids=lambda c: c["why"])
def test_an_entry_is_at_its_path(tmp_path: Path, case: dict):
    cache = Cache(tmp_path, max_bytes=2**20)
    given = Given(case["tenant"], case["key"])
    data = base64.b64decode(FIXTURES["stream"]["base64"])
    cache.put_bytes(given, data, kind=case["kind"], attrs=case["attrs"])

    entry = tmp_path / case["entry"]
    assert entry.read_bytes() == data
    assert cache.get_path(given) == entry
    sidecar = json.loads((tmp_path / case["sidecar"]).read_text("utf-8"))
    assert sidecar.pop("created_at") == entry.stat().st_mtime
    assert sidecar == {"kind": case["kind"], "size_bytes": len(data), "attrs": case["attrs"]}


@pytest.mark.parametrize("key", FIXTURES["refused_keys"])
def test_a_key_that_is_not_a_hash_is_refused(cache: Cache, key: str):
    with pytest.raises(ValueError, match="lowercase hex"):
        cache.put_bytes(Given("acme", key), b"x")
    with pytest.raises(ValueError, match="lowercase hex"):
        cache.get_bytes(Given("acme", key))


@pytest.mark.parametrize("case", FIXTURES["entries"], ids=lambda c: c["why"])
def test_an_entry_is_checked(tmp_path: Path, case: dict):
    """Laid down as another implementation would, then read here."""
    given = Given("acme", "ab" * 32)
    stem = tmp_path / layout.entry_stem(given.tenant, given.key)
    stem.parent.mkdir(parents=True)
    entry = stem.with_name(f"{stem.name}.{case['kind']}")
    entry.write_bytes(base64.b64decode(case["base64"]))
    if case["sidecar"] is not None:
        stem.with_name(stem.name + ".meta.json").write_text(case["sidecar"], "utf-8")
    cache = Cache(tmp_path, max_bytes=2**20)

    assert (cache.get_path(given) is not None) == case["good"]
    assert entry.exists() == case["good"]


def test_the_fixture_stream_decodes():
    pa = pytest.importorskip("pyarrow")
    table = pa.ipc.open_stream(base64.b64decode(FIXTURES["stream"]["base64"])).read_all()
    assert table.to_pydict() == FIXTURES["stream"]["columns"]
