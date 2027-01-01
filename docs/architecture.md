# Architecture overview

Tortoise is a single-node, durable key-value store and vector database built around an immutable log-structured merge tree (LSM) and persistent copy-on-write branching. Making a branch copies only pointers, reads are lock-free against immutable snapshots, and writes confirm only after hitting disk via a CRC32-checksummed write-ahead log (WAL).

![Tortoise system topology from network listeners through LsmEngine to WAL, SSTables, and read caches](diagrams/system-topology.excalidraw)

> [!TIP]
> Every box in the diagram above is clickable and jumps to the matching guide or architecture deep dive.

## Deep dives

::: cards

- [Branching & 3-way merge](architecture-branching.md) Persistent `imbl::OrdMap` structural sharing, `RecentKey` inline optimization, `changes_until` diffing, `MergePlan`, and JSON `FIELDS` merging.
- [Storage, WAL & replication](architecture-storage.md) Single-writer group commit, WAL v3 framing, SSTable v2 layout with LZ4 & Bloom filters, compaction bounds, online backups, and `COPY.FOLLOW 1`.
- [Vectors, BM25 & field indexes](architecture-indexes.md) 4-bit RaBitQ quantization with AVX2 dot products, exact reranking, Okapi BM25 + RRF hybrid search, and lazy vs stored JSON field indexes.
- [Protocol, auth & change watching](architecture-protocol.md) Single-port native/RESP auto-detection, backpressure semaphores, `AccessControl` token scoping, Actix monitoring endpoints, and `ChangeLog` waiters.

:::

## Design philosophy

- **Immutability enables everything.** Once an SSTable (`sst/N.sst`) is flushed, it never changes and its numeric ID is never reused. Branches share SSTable lists, online backups hard-link them while writes continue, live-copy followers fetch only missing IDs, and read caches (block, vector, word, and field indexes) never need invalidation.
- **Single writer, lock-free readers.** All mutations serialize through one writer thread (`Writer` in `src/datastore/lsm.rs`) that batches up to `MAX_BATCH = 1024` commands per `fsync`, then atomically swaps `Arc<RwLock<Branches>>`. Readers take a cloned `Arc<BranchData>` snapshot and run concurrently without holding writer locks.
- **Every byte on disk is checksummed.** WAL batches, SSTable blocks, SSTable metadata indexes, and replication frames all carry CRC32 checksums. A corrupted file or mid-log damage is detected and refused rather than silently returning bad data.
- **Zero-copy branching by construction.** Rather than tagging every row with a branch ID or maintaining separate B-trees per branch, each branch holds a persistent `imbl::OrdMap` of un-flushed recent records plus a shared `FileList` of SSTables. Creating a branch takes constant time regardless of dataset size.
- **Explicit, bounded overload.** Memory for arriving commands, open Redis transactions, unread client answers, concurrent vector searches, and branch diffs is capped by Tokio semaphores. Overload returns `BUSY` immediately instead of exhausting RAM.

## Module map

<div class="filterable" data-label="Filter modules">

| Module | Responsibility |
| --- | --- |
| `src/bin/server.rs` | Server binary entry point: env `Config`, TLS setup (`openssl`), `check` subcommand, open-file scaling, graceful signal shutdown (`8 s` grace). |
| `src/bin/tortoise.rs` | Command-line client binary wrapping the native binary protocol. |
| `src/server/mod.rs` | TCP/TLS listener (`:8089`), connection semaphore (`10,000`), first-byte sniff dispatching to `native` or `resp`. |
| `src/server/metrics.rs` | Prometheus collectors for commands, latency histograms, connections, and replication lag (`ServerMetrics`). |
| `src/routes.rs` | Actix Web HTTP routes (`:8088`): `/`, `/health`, and Bearer-authenticated `/metrics`. |
| `src/native/` | Tortoise native binary protocol (`tortoise/1\n`), request multiplexing (`MAX_WORK = 16`), batching (`MAX_TOGETHER = 128`). |
| `src/resp/` | Redis RESP2/RESP3 parser, reply encoder, session state, and pipelining compatibility layer. |
| `src/commands/` | Protocol-agnostic command layer (`42` shared commands), `Context`, `Turns` fair scheduling, transactions, and limits. |
| `src/auth.rs` | `AccessControl` backed by `tokens.json` (SHA-256 secret hashes), `Scope` (`*` or branch), `Access` (`Read`/`Write`), `in_use` revocation lock, branch expiry loop. |
| `src/limits.rs` | Request concurrency semaphore (`Limits`), command timeout (`30 s`), token timeout (`10 s`), value/key limits. |
| `src/copying.rs` | Network protocol for live-copy replication (`COPY.FOLLOW 1`), CRC32 frame header, heartbeats (`5 s`), silence timeout (`30 s`). |
| `src/backups.rs` | High-level backup folder management (`BACKUP.CREATE`, `BACKUP.LIST`). |
| `src/datastore/lsm.rs` | `LsmEngine`, `Snapshot`, `Branch`, `Writer` thread, group commit, flush/compaction orchestration, large `MergePlan` worker pool. |
| `src/datastore/branches.rs` | Persistent `Branches`, `BranchData`, `State`, `imbl::OrdMap` recent map, record grouping (`InMemory`), `changes_until` diffing. |
| `src/datastore/recent_key.rs` | `32`-byte `RecentKey` enum (`Inline` up to `30` UTF-8 bytes, else `Arc<str>`). |
| `src/datastore/merge.rs` | 3-way `MergePlan`, `recheck` for concurrent edits, `preview` pagination, `IFCURRENT` check. |
| `src/datastore/fields.rs` | Recursive JSON object field-by-field merger (`combine`, `MAX_DEPTH = 32`, raw-value preservation). |
| `src/datastore/wal.rs` | Write-ahead log (`wal.log`, version `3`), `\t`-prefixed CRC32 batches, rewrite/compaction, tail truncation & recovery. |
| `src/datastore/table.rs` | Immutable SSTable (`sst/N.sst`, version `2`), `4 KiB` blocks, optional LZ4 compression, FNV-1a/splitmix64 Bloom filter, `MetaWriter`/`MetaReader`. |
| `src/datastore/tables.rs` | Multi-SSTable reads, `pick_merge` / `pick_stale` compaction selection, tombstone GC, legacy format conversion. |
| `src/datastore/blocks.rs` | Sharded 2-generation (`recent`/`old`) `BlockCache` with scan-resistant `peek`/`offer_if_room`. |
| `src/datastore/update.rs` | `Version` (`timestamp-crc32`), `Expected` CAS conditions (`Missing`/`Exists`/`Version`), multi-key `Update`. |
| `src/datastore/change_log.rs` | Lazy in-memory `ChangeLog` (`16 MiB` cap) and prefix-indexed `BTreeMap` `Waiters` for `KV.CHANGES`. |
| `src/datastore/index.rs` | Lazy in-memory `IndexCache` (`64 MiB`, 2-gen) storing sorted `(crc32(text), block)` pairs per `256 KiB` part. |
| `src/datastore/stored_index.rs` | Persistent `StoredIndex` (`\0i{id}\0...`), `Building`/`Ready`/`Dropping` stages, overflow `Budget`. |
| `src/datastore/vectors/` | Vector records (`\0s`, `\0v`), `PartCache`, RaBitQ 4-bit `code.rs` (`AVX2`), `search.rs`, `filter.rs`, `packed.rs`, `words.rs` (BM25 + RRF). |
| `src/datastore/backup.rs` | Point-in-time backup writer using hard links for shared SSTs, full checksum verification, atomic directory rename. |
| `src/datastore/follow.rs` | Follower/leader engine integration (`Feed`, `Follower`, `FileStamp`, `SavedBatch`). |
| `src/datastore/history.rs` | `history.json` split-brain and truncation-divergence guard (`History`, `Earlier`). |
| `src/datastore/disk.rs` | Filesystem abstraction (`read_if_in_memory` via `preadv2` `RWF_NOWAIT` on Linux glibc; simulated disk for anomaly tests). |
| `src/datastore/anomalies.rs` | SQLite-style fault-injection tests simulating disk errors and power cuts at every write point. |

</div>

## Related user docs

- [How it works](concepts.md) — high-level conceptual introduction.
- [Storage format](format.md) — on-disk compatibility rules and format versioning.
- [Protocol](protocol.md) — wire-level specification for client authors.
- [Testing](testing.md) — how fuzzing, model checking, and anomaly tests verify Tortoise.
