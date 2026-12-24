# Changelog

## Unreleased

- `Cache`: a directory of immutable entries under keys the caller hashes, shared by any
  number of processes, held to a size by evicting the entries written first.
- `recondo.arrow`: a table as one uncompressed IPC stream, written with arro3 or pyarrow
  and read through a memory map with pyarrow.
- `shared_memory_root`: a private directory in `/dev/shm`, sized and checked before use.
- Layout version 1, in `docs/layout.md`, with `fixtures/layout-v1.json`.
