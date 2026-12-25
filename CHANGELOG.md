# Changelog

## 0.2.0 - 2026-12-24

- Entries are evicted in the order of their last use, not of their put. A hit, or a put of
  an entry that is there, moves the entry's mtime to now, at most once a minute. A root of
  0.1 needs no change, and processes of both versions can share one. `Entry.created_at` is
  still when the entry was put. An entry with no sidecar, or a damaged one, keeps the order
  of its put.

## 0.1.1 - 2026-12-24

- On a platform that does not say when it went down (Windows), an entry is flushed to the
  disk before its rename. A power loss there could leave one with zeros in the middle,
  which nothing noticed. The layout's version stays 1: only a writer does more.
- What `on_evict` raises comes once the put is done; `put_file` could leave its source.
- An entry that another process evicted first is no longer counted or reported as evicted
  here.
- Room that another process made on a full disk no longer stops this one evicting for 10
  seconds.
- On Windows, entries under a folder with the read-only attribute can be removed again.
- A root emptied while a cache is open notices the next restart of the machine again: its
  boot marker was not written back.
- `Cache.clear` returns how many entries the system would not remove, and raises `OSError`
  if it could not list a directory. It passed for an empty one.
- If a directory cannot be listed when a root is opened after a restart, the next open looks
  again for what the restart may have damaged.
- After an error, `get_arrow` and `get_table` close the file, which Windows would not
  delete while the error was alive. Their docstring no longer promises that damage in the
  middle of an entry raises.

## 0.1.0 - 2026-12-24

- `Cache`: a directory of immutable entries under keys the caller hashes, shared by any
  number of processes, held to a size by evicting the entries written first.
- `Cache.entries` lists what is in a root, and `on_evict` is told of each eviction.
- `recondo.arrow`: a table as one uncompressed IPC stream, written with arro3 or pyarrow
  and read through a memory map with pyarrow.
- `shared_memory_root`: a private directory in `/dev/shm`, sized and checked before use.
- Layout version 1, in `docs/layout.md`, with `fixtures/layout-v1.json`.
