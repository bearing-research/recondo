# recondo

A cache for bytes that never change, in a directory on local disk or in shared memory.
A key is a hash of everything that determines the bytes, so an entry is never stale and
the only question is what to evict. Any number of processes share a root, with no daemon
and no lock. An Arrow table is stored as one uncompressed IPC stream, which a reader maps
instead of copying.

The core needs only Python. Arrow comes with an extra:

```bash
pip install "recondo[arro3]"    # writes Arrow entries, reads them into a copy
pip install "recondo[pyarrow]"  # writes them, and maps them without a copy
```

```python
import hashlib
from dataclasses import dataclass
from pathlib import Path

import pyarrow as pa

from recondo import Cache
from recondo.arrow import get_arrow, put_arrow


@dataclass(frozen=True)
class Scan:
    tenant: str
    file: str
    row_group: int

    def hex(self) -> str:
        # Everything that determines the bytes, the tenant included.
        return hashlib.sha256(repr(self).encode()).hexdigest()


cache = Cache(Path.home() / ".cache" / "my-app", max_bytes=10 * 2**30)
key = Scan("acme", "s3://lake/events/part-0.parquet", 0)

put_arrow(cache, key, pa.table({"id": [1, 2, 3]}))
get_arrow(cache, key).read_all()  # its buffers point into the file
cache.get_path(key)  # for any other reader, such as polars.read_ipc_stream
```

## Between processes

On Linux a root in `/dev/shm` is shared memory. One process puts a table, and any process
that knows the key maps it:

```python
from recondo import Cache, shared_memory_root

budget = 2 * 2**30
root = shared_memory_root("my-app", max_bytes=budget)
cache = Cache(root, max_bytes=budget, watermark=0.5)
```

An evicted table stays mapped in whoever holds it, and its memory comes back when the last
of them lets go. Docker gives a container 64 MB of `/dev/shm` unless it is started with
`--shm-size`; a budget that does not fit is refused.

## Watching it

`cache.stats()` counts what this process did, per tenant if asked; `cache.entries()` lists
every entry with the `attrs` it was put with; and `Cache(..., on_evict=report)` calls
`report` with what each eviction removed.

## What it promises

- **A key's bytes never change.** That is the caller's promise. A put of a key that is
  there keeps what is there.
- **An entry appears whole or not at all**, by a rename. A put the disk refuses is logged
  and is a miss later; it does not raise.
- **It may forget anything.** The entries used longest ago are evicted when the root passes
  `max_bytes`, or when the disk is full. The cap is a soft one: what was added in the last
  few seconds stays, and each process looks at the others' puts only once for every tenth
  of the cap it puts itself. Nothing is fsynced: the first open after the machine went down
  drops what was put in the minute before. (Windows does not say that it went down, so there
  each entry is flushed as it is put.) Keep what you cannot recompute somewhere else.
- **Whoever can write to a root decides what its readers get.** A root is made private to
  its user, and `shared_memory_root` refuses one that somebody else made. `Cache` takes an
  existing directory as it is, so keep a root out of `/tmp`.

The directory is a [specified layout](https://github.com/bearing-research/recondo/blob/main/docs/layout.md) with
[fixtures](https://github.com/bearing-research/recondo/blob/main/fixtures/layout-v1.json), so another language can read and write it.

## Development

```bash
uv sync --all-extras
uv run pytest
uv run pre-commit run --all-files
```
