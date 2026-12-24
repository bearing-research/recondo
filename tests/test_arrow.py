from __future__ import annotations

import errno
import subprocess
import sys
import tracemalloc
from pathlib import Path

import arro3.io
import pyarrow as pa
import pytest
from arro3.io import read_ipc_stream

import recondo.arrow
from recondo import Cache, Key, layout
from recondo.arrow import encode_arro3, encode_pyarrow, get_arrow, get_table, put_arrow

ENCODERS = [encode_arro3, encode_pyarrow]
ORDERED = pa.DictionaryArray.from_arrays([0, 1, 0], ["low", "high"], ordered=True)

TABLES = {
    "plain": pa.table({"id": range(1000), "x": [i / 7 for i in range(1000)]}),
    "nulls and text": pa.table({"s": ["a", None, "é" * 50], "b": [True, None, False]}),
    "nested": pa.table({"l": [[1, 2], [], None], "d": [{"a": 1}, {"a": None}, None]}),
    "dictionary": pa.table({"c": pa.array(["x", "y", "x"]).dictionary_encode()}),
    "a slice": pa.table({"id": range(1000), "s": [str(i) for i in range(1000)]}).slice(500, 7),
    "no rows": pa.table({"id": pa.array([], pa.int64())}),
    "no columns": pa.table({}),
    "several batches": pa.concat_tables([pa.table({"id": [i]}) for i in range(5)]),
    "schema metadata": pa.table({"id": [1]}).replace_schema_metadata({"k": "v"}),
}


def table_of(cache: Cache, key: Key) -> pa.Table:
    table = get_table(cache, key)
    assert isinstance(table, pa.Table)
    return table


def arro3_alone(monkeypatch) -> None:
    monkeypatch.setattr(recondo.arrow, "_HAS_PYARROW", False)


@pytest.mark.parametrize("encoder", ENCODERS)
@pytest.mark.parametrize("table", TABLES.values(), ids=TABLES.keys())
def test_either_library_reads_what_either_wrote(cache, key, monkeypatch, encoder, table):
    put_arrow(cache, key("a"), table, encoder=encoder)
    assert table_of(cache, key("a")).equals(table, check_metadata=True)
    arro3_alone(monkeypatch)
    copy = get_table(cache, key("a"))
    assert type(copy).__module__.startswith("arro3")
    assert pa.table(copy).equals(table, check_metadata=True)


@pytest.mark.parametrize(
    "column",
    [
        ORDERED,
        pa.StructArray.from_arrays([ORDERED], ["x"]),
        pa.ListArray.from_arrays([0, 1, 3], ORDERED),
        pa.MapArray.from_arrays([0, 1, 3], ["a", "b", "c"], ORDERED),
    ],
    ids=["column", "in a struct", "in a list", "in a map"],
)
def test_an_ordered_dictionary_stays_ordered(cache: Cache, key, column):
    table = pa.table({"x": column})
    put_arrow(cache, key("a"), table)
    assert table_of(cache, key("a")).schema.equals(table.schema)


def test_the_default_encoder_aligns_to_64_bytes(cache: Cache, key):
    put_arrow(cache, key("a"), TABLES["plain"])
    put_arrow(cache, key("b"), TABLES["plain"], encoder=encode_arro3)
    assert cache.get_bytes(key("a")) == cache.get_bytes(key("b"))


@pytest.mark.parametrize("encoder", ENCODERS)
def test_an_entry_is_uncompressed_and_aligned(cache: Cache, key, encoder):
    """Every buffer lies in the file as it will lie in memory, or it could not be mapped."""
    table = pa.table({"x": pa.array([1] * 100_000, pa.int64()), "s": ["ab"] * 100_000})
    put_arrow(cache, key("a"), table, encoder=encoder)
    path = cache.get_path(key("a"))
    assert path is not None and path.stat().st_size > table.nbytes

    mapped = pa.memory_map(str(path))
    whole = mapped.read_buffer()
    before = pa.total_allocated_bytes()
    read = pa.ipc.open_stream(whole).read_all()
    assert pa.total_allocated_bytes() == before
    alignment = 64 if encoder is encode_arro3 else 8
    for column in read.columns:
        for buffer in filter(None, column.chunk(0).buffers()):
            assert whole.address <= buffer.address < whole.address + whole.size
            assert (buffer.address - whole.address) % alignment == 0


def test_a_reader_maps_the_file(cache: Cache, key):
    put_arrow(cache, key("a"), pa.table({"x": range(1_000_000)}))
    before = pa.total_allocated_bytes()
    tracemalloc.start()
    try:
        table = table_of(cache, key("a"))
        assert tracemalloc.get_traced_memory()[1] < 2**20
    finally:
        tracemalloc.stop()
    assert table["x"][999_999].as_py() == 999_999
    assert pa.total_allocated_bytes() == before


def test_a_mapped_table_outlives_its_entry(cache: Cache, key):
    put_arrow(cache, key("a"), pa.table({"x": range(100_000)}))
    table = table_of(cache, key("a"))
    assert cache.delete(key("a"))
    assert not cache.contains(key("a"))
    assert table["x"].to_pylist() == list(range(100_000))


def test_a_miss_is_none(cache: Cache, key, monkeypatch):
    assert get_arrow(cache, key("a")) is None
    assert get_table(cache, key("a")) is None
    # Evicted between the check and the open.
    monkeypatch.setattr(Cache, "get_path", lambda self, key: Path(self.root) / "gone")
    assert get_arrow(cache, key("a")) is None
    arro3_alone(monkeypatch)
    assert get_arrow(cache, key("a")) is None


def test_an_entry_that_cannot_be_opened_now_is_a_miss_and_is_kept(cache: Cache, key, monkeypatch):
    table = pa.table({"x": [1, 2, 3]})
    put_arrow(cache, key("a"), table)

    def no_descriptors(path):
        raise OSError(errno.EMFILE, "Too many open files")

    with monkeypatch.context() as patch:
        patch.setattr(pa, "memory_map", no_descriptors)
        assert get_table(cache, key("a")) is None
    with monkeypatch.context() as patch:
        patch.setattr(recondo.arrow, "_HAS_PYARROW", False)
        patch.setattr(arro3.io, "read_ipc_stream", no_descriptors)
        assert get_table(cache, key("a")) is None
    assert table.equals(get_table(cache, key("a")))


@pytest.mark.parametrize("message", ["schema", "batch"])
def test_an_entry_that_does_not_parse_can_be_deleted_where_it_raised(cache: Cache, key, message):
    put_arrow(cache, key("a"), pa.table({"x": [1, 2, 3]}))
    path = cache.get_path(key("a"))
    assert path is not None
    data = bytearray(path.read_bytes())
    start = 8 if message == "schema" else data.index(layout.STREAM_HEAD, 4) + 8
    data[start : start + 64] = bytes(64)
    path.write_bytes(data)

    try:
        get_table(cache, key("a"))
    except (pa.ArrowException, OSError):
        # The error is alive here, and must not hold the file: Windows would keep it.
        if sys.platform == "linux":
            assert str(path) not in Path("/proc/self/maps").read_text()
        assert cache.delete(key("a"))
    else:
        pytest.fail("the damage was not raised")
    assert not cache.contains(key("a"))


def test_a_reader_is_stored_batch_by_batch(cache: Cache, key):
    schema = pa.schema({"x": pa.int64()})
    batches = [pa.record_batch({"x": [i] * 10}, schema=schema) for i in range(3)]
    put_arrow(cache, key("a"), pa.RecordBatchReader.from_batches(schema, iter(batches)))
    reader = get_arrow(cache, key("a"))
    assert isinstance(reader, pa.RecordBatchReader)
    assert list(reader) == batches


@pytest.mark.parametrize("encoder", ENCODERS)
def test_a_source_that_fails_midway_raises_and_stores_nothing(cache: Cache, key, encoder):
    schema = pa.schema({"x": pa.int64()})

    def source():
        yield pa.record_batch({"x": [1]}, schema=schema)
        raise OSError("the lake went away")

    # arro3 raises a plain Exception, its own of the source's.
    with pytest.raises(Exception, match="the lake went away"):
        put_arrow(
            cache,
            key("a"),
            pa.RecordBatchReader.from_batches(schema, source()),
            encoder=encoder,
        )
    assert not cache.contains(key("a"))


@pytest.mark.skipif(not Path("/dev/full").exists(), reason="needs /dev/full")
@pytest.mark.parametrize("encoder", ENCODERS)
def test_a_full_disk_is_a_miss(cache: Cache, key, monkeypatch, caplog, encoder):
    file = recondo.core._File
    monkeypatch.setattr(recondo.core, "_File", lambda *_: file(Path("/dev/full"), "w", 2**30))
    put_arrow(cache, key("a"), pa.table({"x": range(1_000_000)}), encoder=encoder)
    assert "No space left" in caplog.text


def test_what_is_not_a_table_is_refused(cache: Cache, key):
    with pytest.raises(TypeError, match="__arrow_c_stream__"):
        put_arrow(cache, key("a"), [1, 2, 3])  # ty: ignore[invalid-argument-type]


def test_an_encoder_that_writes_no_stream_is_refused(cache: Cache, key):
    with pytest.raises(ValueError, match="IPC stream"):
        put_arrow(cache, key("a"), pa.table({}), encoder=lambda data, file: file.write(b"parquet"))
    assert not cache.contains(key("a"))


def test_other_libraries_tables_are_stored(cache: Cache, key):
    put_arrow(cache, key("a"), TABLES["plain"])
    path = cache.get_path(key("a"))
    assert path is not None
    put_arrow(cache, key("b"), read_ipc_stream(path).read_all())
    assert table_of(cache, key("b")).equals(TABLES["plain"])
    assert path.suffix == f".{layout.ARROW}"


def test_the_import_names_the_extras():
    code = (
        "import sys; sys.meta_path.insert(0, type('No', (), {'find_spec': staticmethod("
        "lambda name, *_: (_ for _ in ()).throw(ModuleNotFoundError(name)) "
        "if name.partition('.')[0] in ('arro3', 'pyarrow') else None)}))\n"
        "import recondo\n"
        "import importlib.util as u; u.find_spec = lambda name: None\n"
        "try: import recondo.arrow\n"
        "except ImportError as exc: print(exc)"
    )
    out = subprocess.check_output([sys.executable, "-c", code], text=True)
    assert "recondo[arro3]" in out and "recondo[pyarrow]" in out
