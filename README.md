# searchnos-db

searchnos-db is a local Nostr event store library. Its storage layer is implemented directly in this repository as an internal Rust module instead of being used as an external crate or path dependency.

Events are stored as `ndb_note` payloads. Recent writes go to a hot append-only event file, and older data is compacted into per-day partition files with sidecar search and visibility indexes. Queries use NIP-01 filters plus NIP-50-style `search` terms.

The crate is a library. The [searchnos](https://github.com/darashi/searchnos) relay builds on it and provides the command-line tools (`stat`, `compact`, `reindex`, `import`, `dump`, `load`).

## Highlights

- **Local storage layer**: stores event packets in `hot.events`, per-day partition files, search sidecars, and a visibility LMDB used by the storage layer.
- **NIP-01 query support**: filters by ids, authors, kinds, time ranges, limits, and single-letter generic tags.
- **NIP-50 search support**: normalizes searchable text and uses partition search sidecars when available.
- **Deletion and replaceable visibility**: stores raw events append-only, while every query, with or without a `search` term, hides deleted events and superseded replaceable/addressable events.
- **Dump/load API**: exports and imports raw `ndb_note` payloads using a simple length-prefixed binary stream.

> Stability notice: searchnos-db is under active development. Public interfaces and on-disk storage formats may change without prior notice.

## Storage Layout

Given a storage directory such as `./data`, searchnos-db manages these files under it:

```text
./data/
  hot.events
  partitions/
    <unix-day>.events
    <unix-day>.search
  visibility/
    data.mdb
    lock.mdb
```

`hot.events` contains newly appended event packets. When the hot file exceeds the configured size, storage rotates and compacts it into per-day partition files under `partitions/`. The `.search` sidecars support search queries, and `visibility/` stores deletion and replaceable-event visibility metadata.

On startup, storage reads `hot.events` up to its first incomplete or invalid record. Before truncating the damaged suffix, it saves the complete original file as `corrupt-<timestamp>-hot.events` and logs the backup path and retained byte and event counts. Records after the first damaged record are not loaded, even if some are intact; the backup preserves them for manual recovery. If the backup cannot be written and synced, opening storage fails without truncating the hot file. The same recovery applies to interrupted `hot.events.compacting-*` files before compaction resumes, with their original names included in the backup names. Partition files remain strict: corrupt partitions cause an error.

Failed hot-file appends roll back to the file's previous length. If rollback also fails, or no new hot file can be opened after rotating the full one for compaction, further appends are rejected until storage is reopened.

The `.search` files are derived data that can be rebuilt from their matching `.events` files. Opening storage does not reindex. `reindex` rebuilds missing, stale, or unreadable sidecars while leaving current sidecars intact, and `reindex_all` rebuilds every sidecar. A sidecar is stale when it was written for other searchable kinds or under earlier text extraction rules. Search queries repair a missing or unreadable partition sidecar on demand and use the rebuilt sidecar in the same query when repair succeeds. They keep searching a stale sidecar until reindex rebuilds it, so after the searchable kinds or the text rules change, search results follow the old text for partitions not yet rebuilt. Reindex can run while the same `SearchnosDB` serves queries. Opening storage takes a lock on the directory, so another process cannot open it to reindex while a server holds it. Reindexing writes rebuilt sidecars through a temporary file followed by an atomic rename.

This repository contains the storage source directly under `src/storage/`. Keep storage changes local to that module unless the project intentionally moves back to an external crate.

## Current Scope

Included:

- Event append and query through the local storage layer.
- Search sidecar creation during compaction.
- Reindex implementation inside `src/storage`.

Not included:

- Relay connections and negentropy reconciliation, which searchnos implements.
- Automatic purge policy behavior from the older LMDB-backed implementation.

## Getting Started

Add the crate as a dependency:

```toml
[dependencies]
searchnos-db = { git = "https://github.com/darashi/searchnos-db" }
```

## Library Usage

The crate exposes `SearchnosDB` as the high-level API. It accepts event JSON,
verifies events before inserting them, returns query results as event JSON, and
provides dump/load helpers.

```rust
use searchnos_db::{InsertOptions, SearchnosDB};

let db = SearchnosDB::open("./data")?;

let raw_event = r#"{"id":"...","pubkey":"...","kind":1,"content":"hello","tags":[],"created_at":0,"sig":"..."}"#;
db.insert_event_json(raw_event, InsertOptions::default())?;
```

Configure subscription snapshot and automatic compaction workers with
`SearchnosDBOptions` when opening a database:

```rust
use std::num::NonZeroUsize;
use searchnos_db::{SearchnosDB, SearchnosDBOptions};

let db = SearchnosDB::open_with_options(
    "./data",
    SearchnosDBOptions {
        snapshot_workers: NonZeroUsize::new(4).unwrap(),
        compact_workers: NonZeroUsize::new(4),
        ..SearchnosDBOptions::default()
    },
)?;
```

Maintenance operations are also available from Rust:

```rust
db.compact()?;
db.reindex()?;
db.reindex_all()?;
```

### Query from Rust

```rust
use searchnos_db::SearchnosDB;

let db = SearchnosDB::open("./data")?;
let events = db.query(r#"{"limit":100}"#)?;
```

Use `stream_query` when the caller wants to process matching events without materializing the full result vector:

```rust
db.stream_query(r#"{"limit":100}"#, |event_json| {
    // Process event JSON here.
    true
})?;
```

Return `false` from the callback to stop delivery early.

### Dump and load

`dump_events` writes query-visible `ndb_note` payloads as a repeated sequence of:

1. 4-byte unsigned payload length encoded as big-endian `u32`
2. Raw `ndb_note` payload bytes of that length

`load_events` reads that format, verifies each event, and appends valid payloads to storage. Invalid records are skipped with a warning. The `_with_progress` variants report progress through a callback.

### Subscriptions

Initial snapshots created by `subscribe` start immediately when a snapshot
worker is idle. When every worker is busy, pending subscriptions are grouped
into balanced batches and assigned as workers become available. Each worker
scans a daily search index once for its whole batch, including subscriptions
with different search terms. Results retain each subscription's filter order,
per-filter limits, event deduplication, and newest-first ordering. After `EOSE`,
matching events continue through the live subscription path.

Live delivery matches each inserted event against the subscription filters
without checking what storage already holds. An event inserted again, an older
version of a replaceable event, or an event already deleted is still delivered.
Clients are expected to deduplicate by id and keep the newest replaceable
version. If a snapshot batch fails with a storage error,
every subscription in that batch ends.

## Development Workflow

Run the following checks before sending changes:

```bash
cargo fmt
cargo check
cargo clippy
cargo test
```

## License

See [`LICENSE`](./LICENSE).
