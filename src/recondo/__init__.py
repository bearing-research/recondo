"""A cache for bytes that never change, on local disk or shared memory.

The core here is stdlib only. ``recondo.arrow`` stores and maps Arrow tables, and needs
the ``arro3`` or the ``pyarrow`` extra. ``docs/layout.md`` specifies the directory.
"""

from recondo.core import Cache, EvictionReport, Key, Stats
from recondo.memory import shared_memory_root

__all__ = ["Cache", "EvictionReport", "Key", "Stats", "shared_memory_root"]
