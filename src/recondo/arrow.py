"""Arrow tables as entries: one uncompressed IPC stream each, mapped rather than copied.

Any object with ``__arrow_c_stream__`` can be stored (a pyarrow, Polars or arro3 table, a
DuckDB result). Two libraries can encode one: arro3 (``recondo[arro3]``), the default when it
is installed, which aligns every buffer to 64 bytes, and pyarrow (``recondo[pyarrow]``), to
8. Only pyarrow can read an entry without copying it, so it is the reader when it is
installed.

Neither is needed to read what is here: ``Cache.get_path`` gives the file to any Arrow
reader, such as ``polars.read_ipc_stream``.
"""

from __future__ import annotations

from collections.abc import Callable
from importlib.util import find_spec
from typing import TYPE_CHECKING, BinaryIO, Protocol, runtime_checkable

from recondo.core import Cache, Key
from recondo.layout import ARROW, Attrs

if TYPE_CHECKING:
    import arro3.core
    import pyarrow as pa


@runtime_checkable
class ArrowStream(Protocol):
    """A table of any library that speaks Arrow's PyCapsule interface."""

    def __arrow_c_stream__(self, requested_schema: object | None = None) -> object: ...


# Writes a table, uncompressed, as one IPC stream to a binary file.
type Encoder = Callable[[ArrowStream, BinaryIO], object]

_HAS_ARRO3 = find_spec("arro3") is not None and find_spec("arro3.io") is not None
_HAS_PYARROW = find_spec("pyarrow") is not None

if not (_HAS_ARRO3 or _HAS_PYARROW):
    raise ImportError("recondo.arrow needs recondo[arro3] or recondo[pyarrow]")


def encode_arro3(data: ArrowStream, file: BinaryIO) -> None:
    from arro3.io import write_ipc_stream

    # Its default is LZ4, which no reader can map.
    write_ipc_stream(data, file, compression=None)


def encode_pyarrow(data: ArrowStream, file: BinaryIO) -> None:
    import pyarrow as pa
    from pyarrow import ipc

    reader = pa.RecordBatchReader.from_stream(data)
    options = ipc.IpcWriteOptions(compression=None)
    with ipc.new_stream(file, reader.schema, options=options) as writer:
        for batch in reader:
            writer.write_batch(batch)


def encode(data: ArrowStream, file: BinaryIO) -> None:
    """The default: arro3 when it is installed, for its alignment, but for a schema with an
    ordered dictionary, which arro3 reads as unordered, pyarrow when that is."""
    if not _HAS_ARRO3:
        encode_pyarrow(data, file)
        return
    if _HAS_PYARROW:
        import pyarrow as pa

        # Read once: what is left to encode is this reader's.
        data = pa.RecordBatchReader.from_stream(data)
        if any(_has_ordered_dictionary(field.type) for field in data.schema):
            encode_pyarrow(data, file)
            return
    encode_arro3(data, file)


def _has_ordered_dictionary(kind: pa.DataType) -> bool:
    import pyarrow as pa

    if isinstance(kind, pa.BaseExtensionType):
        return _has_ordered_dictionary(kind.storage_type)
    if pa.types.is_dictionary(kind):
        return kind.ordered or _has_ordered_dictionary(kind.value_type)
    return any(_has_ordered_dictionary(kind.field(i).type) for i in range(kind.num_fields))


def put_arrow(
    cache: Cache,
    key: Key,
    data: ArrowStream,
    *,
    attrs: Attrs | None = None,
    encoder: Encoder = encode,
) -> None:
    """Store *data* as :meth:`~recondo.Cache.put_stream` does, batch by batch.

    A stream that can be read once is consumed, or left unread when the entry is already
    there. arro3 keeps no dictionary's *ordered* flag, on a write or a read, so with it
    alone an ordered categorical comes back unordered.
    """
    if not isinstance(data, ArrowStream):
        raise TypeError(f"{type(data).__name__} has no __arrow_c_stream__")
    cache.put_stream(key, lambda file: encoder(data, file), kind=ARROW, attrs=attrs)


def get_arrow(cache: Cache, key: Key) -> pa.RecordBatchReader | arro3.core.RecordBatchReader | None:
    """A record batch reader over the entry, or ``None`` on a miss.

    With pyarrow it is a ``pyarrow.RecordBatchReader`` whose batches point into a memory map
    of the file, valid for as long as they are held, an eviction notwithstanding. With arro3
    alone it is an ``arro3.core.RecordBatchReader`` over a copy.

    Only an entry's first and last bytes are checked. Damage between them raises whatever the
    library raises, reads as other values, or can crash it: Arrow readers trust their input.
    An entry that does raise is there until :meth:`Cache.delete`.
    """
    path = cache.get_path(key)
    if path is None:
        return None
    # A file that cannot be opened now was evicted since, or this process has no descriptors
    # left: a miss, as for get_bytes. What is wrong inside it is raised.
    if _HAS_PYARROW:
        import pyarrow as pa
        from pyarrow import ipc

        try:
            source = pa.memory_map(str(path))
        except OSError:
            return None
        try:
            return ipc.open_stream(source)
        except (pa.ArrowException, OSError):
            source.close()  # see get_table
            raise
    from arro3.io import read_ipc_stream

    try:
        return read_ipc_stream(path)  # its errors about what is inside are not OSErrors
    except OSError:
        return None


def get_table(cache: Cache, key: Key) -> pa.Table | arro3.core.Table | None:
    """The whole entry as one table, of the library :func:`get_arrow` reads with."""
    reader = get_arrow(cache, key)
    if reader is None:
        return None
    try:
        return reader.read_all()
    finally:
        # Or an error's traceback would keep the file mapped, and Windows does not delete
        # one that is.
        del reader
