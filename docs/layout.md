# Layout version 1

What is on disk, for anyone who reads or writes a root without this package. The files
under [`fixtures/`](../fixtures) give inputs and the exact paths, sidecars and checks they
must produce.

```
<root>/
  v1/
    boot_id                       the machine's boot id when the root was last opened
    index.sqlite                  reserved; nothing writes it
    <tenant>/<hh>/<hh>/
      <key>.arrowstream           an Arrow entry, or
      <key>.bin                   an entry of any other bytes
      <key>.meta.json             its sidecar
      <key>.pin                   present while the entry is pinned
      <key>.<random>.tmp          a write in progress
```

## Names

1. `<key>` is the caller's hash of everything that determines the bytes, the tenant
   included: 32 to 128 lowercase hex digits. The two `<hh>` are its first and second pairs.
2. `<tenant>` is the first 8 hex digits of the SHA-256 of the tenant's name in UTF-8.
3. A key has one entry, of one kind, and always the same content. Two encoders may write
   one table as different bytes; either may stand.

## Entries

4. An `.arrowstream` entry is one Arrow IPC **stream**, uncompressed, of any number of
   record batches. It begins with `ff ff ff ff` and ends with `ff ff ff ff 00 00 00 00`.
   Buffers should be aligned to 64 bytes and must be aligned to 8.
5. A sidecar is a UTF-8 JSON object: `kind` (the entry's extension), `size_bytes`,
   `created_at` (epoch seconds, the entry's mtime when it was put), `attrs` (an object for
   the caller, which nothing here reads), and optionally `content_sha256`. A reader ignores
   members it does not know.

## Writing

6. Write the entry to a `.tmp` file in its own directory, then rename it onto its name.
   Then the same for the sidecar. If the sidecar cannot be written, remove the entry. Give
   a file that was written long ago the current mtime before it gets its `.tmp` name, or
   rule 13 takes it for a dead writer's.
7. An entry that is there and whole is not written again. Two writers may still race:
   both renames succeed and the last one stands. Where the system refuses to replace a file
   in use (Windows), the entry already there stands, and the put has succeeded.
8. Nothing is fsynced where rule 14 can be followed. Where the platform has no boot id,
   flush the entry's file before its rename; if that fails, so does the put.
9. The root's mode and owner are the caller's choice, and what is in it is as open as it is:
   directories take its mode, files the same without the execute bits. A writer that finds
   no root does not make one.

## Reading

10. Check an entry before handing it out, by its path as much as by its bytes: an
   `.arrowstream` by the two markers of rule 4, a `.bin` by its sidecar's `size_bytes`. One
   that fails is removed and is a miss. The check finds an empty, zeroed or truncated file,
   not damage in the middle of one.
11. An entry with no sidecar, or a damaged one, is good. A sidecar with no entry is nothing.
12. An entry's mtime says when it was last used, and orders eviction. A reader may set it
    to now on a hit, at most once a minute, and ignores a refusal. It does not where that is
    earlier than `created_at`, or where there is no sidecar to say when the entry was put.

## Removing

13. Eviction removes entries in the order of their mtimes, any that are over a minute in
    the future first (the clock was wrong), skipping any with a `.pin` file and any whose
    mtime is in the last few seconds or has changed since it was listed. Remove the entry,
    then its sidecar. A file the system will not remove because it is in use is skipped. A
    `.tmp` file or a lone sidecar over an hour old is a dead writer's, and is removed.
14. On opening a root, compare `boot_id` with the machine's: on Linux
    `/proc/sys/kernel/random/boot_id`, on macOS the sysctl `kern.bootsessionuuid`. If they
    differ, the machine went down since, and its last writes may be lost inside files that
    look whole. Take the newest `created_at` of any entry (its mtime where there is no
    sidecar), remove every entry created within 60 seconds of it, pinned or not, and only
    then write the new id. An entry created over a minute in the future does not count as the
    newest, and is removed too. With no `boot_id` file, only write it, and write it with the
    version directory if a put finds that gone; one with anything else
    in it differs, and one that cannot be read is left for the next open, as is one that
    differs where a directory could not be listed. Where the platform has no boot id, rule 8
    does this job.

## Versions

A change to any rule above is a new version directory. A package that writes a later
version may remove earlier ones when it opens a root.
