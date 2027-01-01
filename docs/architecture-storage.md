# Architecture: Storage, WAL & Replication

Tortoise's durability and replication guarantees flow from one rule: **every confirmed write is fsynced in `wal.log`, and every flushed SSTable is immutable and uniquely numbered.** Backups, compaction, crash recovery, and live-copy followers all build directly on those two invariants.

![WAL write path, SSTable v2 layout, compaction, online backups, and live-copy replication](diagrams/storage-wal-replication.excalidraw)

## Write path & group commit

All mutations enter the single `Writer` thread (`src/datastore/lsm.rs`) through an unbounded MPSC channel (`WriterHandle::commands`):

::: steps

1. **Drain & group.** When a write arrives, the writer drains up to `MAX_BATCH = 1024` queued commands so concurrent writers share a single `fsync`.
2. **Validate & index.** Conditions (`KV.UPDATE`, `KV.SET IFVERSION`) are evaluated against the current branch state. If the branch has any `StoredIndex`, `stored_index::changes` computes index record mutations so key writes and index writes enter the **same** WAL batch.
3. **Append & sync.** The writer serializes the batch with a CRC32 header into `wal.log` and calls `sync_data()`.
4. **Publish snapshot.** Only after the sync returns `Ok` does the writer atomically swap the `Arc<RwLock<Branches>>` pointer so readers see the new state.
5. **Notify & reply.** Keys are recorded in `ChangeLog` (waking any `KV.CHANGES` waiters), queued for any connected live-copy `FeedSender`, and `OK` replies are sent to clients.

:::

If `recent` memory across all branches reaches `max_recent_memory` (default `256 MiB`), the writer flushes early. At `2 × max_recent_memory`, incoming writes wait until memory drops.

## Write-ahead log (`src/datastore/wal.rs`)

`wal.log` (current format `VERSION = 3`) uses a self-framing batch layout:

```text
log    : batch*
batch  : '\t', header, entry*
header : {"key":"","value":null,"timestamp":0,"batch":"<16 hex>","len":"<16 hex>","crc":"<8 hex>"}\n
entry  : <JSON Entry>\n
```

- **Why a leading tab?** JSON strings escape literal tab bytes (`\t`), so a raw `0x09` byte can only appear at a batch boundary.
- **Why dummy `key`/`value`/`timestamp` in the header?** Older versions without batch framing treat unknown lines safely and refuse the store instead of silently dropping entries.
- **Batch numbering:** New logs start at `FIRST_BATCH = 1 << 32`. When the log grows beyond `max_log_growth` (`4 MiB`) and twice the current state size, a background rewrite writes the full live state (numbered backwards from the current batch) to a temporary file, calls `sync_all()`, and atomically renames it over `wal.log`.
- **Large sync chunking:** Files larger than `SYNC_EVERY = 4 MiB` sync incrementally so a big write never stalls unrelated syncs for seconds.
- **Binary values:** Valid UTF-8 values serialize as JSON strings; arbitrary bytes serialize as `{"base64":"..."}`.

### Crash recovery

At startup, `Wal::open` verifies every batch's `len` and `crc`:

- **Incomplete final batch:** Because a batch is confirmed only after `sync_data()`, an incomplete or bad-CRC *final* batch can be truncated safely. When a tail batch is dropped, `History::after_loss(batch)` rotates the store's random history name and records `Earlier { name, until: batch }` so followers that saw the dropped batch will refuse to reconnect.
- **Mid-log corruption:** Damage before the last batch means confirmed data was affected. Tortoise refuses to start unless `TORTOISE_RECOVER=1` is explicitly set (see [Damaged files and upgrades](recovery.md)).

## SSTable v2 format (`src/datastore/table.rs`)

Each immutable data file `sst/N.sst` uses little-endian encoding:

```text
block* : entry* crc32
entry  : key_len u32 | value_len u32 | timestamp u128 | kind u8 (0=val, 1=del) | key | value
meta   : version u32 | count u64 | max_timestamp u128 | last_key
       | bloom_hashes u32 | bloom bytes | block_count u32
       | (offset u64, len u32, unpacked_len u32, first_key)* | crc32
footer : meta_offset u64 | meta_len u64 | "TORTSST\0" (8 bytes)
```

Key design choices:

- **Blocks & LZ4 compression:** Uncompressed blocks target `BLOCK_SIZE = 4096` bytes. Each block is compressed with `lz4_flex` only if it saves at least 1 in 8 bytes (`MIN_SAVED = 8`, i.e., `12.5%`). Otherwise `unpacked_len = 0` and the raw block is stored. If *no* block in a file compressed, the file is written as `version = 1` so older Tortoise versions can still read it.
- **Parts (`PART_SIZE = 256 KiB`):** Blocks are grouped by uncompressed byte offset into `256 KiB` logical parts. Vector caches, word indexes, and lazy field indexes all align to part boundaries.
- **Bloom filter:** Stored with `BLOOM_BITS_PER_KEY = 10` and `BLOOM_HASHES = 7` using a fixed, version-independent hash (`FNV-1a` + `splitmix64` finalizer) with Kirsch-Mitzenmacher double hashing. The false-positive probability is roughly:

$$p \approx \left(1 - e^{-k / (m/n)}\right)^k = \left(1 - e^{-7/10}\right)^7 \approx 0.0082$$

- **Streaming metadata (`MetaWriter` / `MetaReader`):** For stores with hundreds of millions of keys, metadata itself reaches gigabytes. Both writing and opening stream metadata in `256 KiB` chunks rather than buffering the whole index in RAM.
- **Zero-wait cache probe:** On Linux glibc, `disk::read_if_in_memory` uses `preadv2` with `RWF_NOWAIT` so `Snapshot::get_quickly` can read OS page-cache blocks in microseconds without blocking on disk I/O.

## Compaction & tombstone GC (`src/datastore/tables.rs`)

Up to `MAX_MERGES = 3` background compaction threads merge neighbouring SSTables into one larger file and commit `Entry::Replace { files, with }` to the WAL.

### Size-tiered selection (`pick_merge`)

A contiguous run of `MERGE_WIDTH` (`4`) to `MAX_MERGE_WIDTH` (`64`) files is eligible if no single file is larger than all the others combined:

$$\max_{i \in [s, e]} \text{size}_i \le \sum_{j \in [s, e]} \text{size}_j - \max_{i \in [s, e]} \text{size}_i$$

Because each rewrite at least doubles a record's file size, write amplification stays logarithmic in the total dataset size: $O(\log_2 N)$ rewrites per record. Compaction respects branch split points (`split[i]`) whenever a branch has `<= MAX_SPLIT_FILES` (`16`) files, avoiding duplicating files shared by other branches unless read fan-out grows too large.

### Stale-space reclamation (`pick_stale`)

Pure size-ratio merging can leave large obsolete files behind when overwritten with deletes or tiny values. `pick_stale` looks for newer runs with at least `1/4` as many records (`STALE_COUNT = 4`) taking less than `1/4` as many bytes (`STALE_BYTES = 4`), samples `SAMPLES = 200` newer keys, and triggers compaction only if estimated freed space reaches `1/4` of total unpacked bytes (`MIN_FREED = 4`).

### Tombstones & safety

- Delete markers (`KIND_DELETE = 1`) are dropped **only** when a compaction includes the oldest SSTable of every branch sharing those files.
- Before starting a large merge, compaction checks free disk space (`MIN_FREE = 1 GiB`) and pauses large merges after failures (`min_merge_pause = 10 s`, backing off up to `1 h`).

## Block cache (`src/datastore/blocks.rs`)

`BlockCache` (default `128 MiB`, `TORTOISE_BLOCK_MEMORY_MB`) caches decompressed SSTable blocks across all branches:

- Sharded into up to `MAX_SHARDS = 16` mutexes (`MIN_SHARD_BYTES = 1 MiB`) hashed by `(table_id + block_idx) % shards`.
- Two-generation eviction per shard (`recent` and `old`): when `recent` fills half the shard budget, `old` is discarded and `recent` rotates into `old`.
- **Scan resistance:** Point reads call `find()`/`offer()` (with 1-in-4 admission sampling `KEEP_ONE_IN = 4` once half full), while scans call `peek()`/`offer_if_room()`, preventing full scans from evicting hot point-read blocks.
- Blocks larger than `MAX_BLOCK = 64 KiB` are never cached.

## Online backups (`src/datastore/backup.rs`)

`BACKUP.CREATE` runs without pausing writes:

1. Clones `Branches` (instant snapshot) so all referenced SSTables stay pinned until the backup ends.
2. Hard-links any `sst/N.sst` already present in the previous backup (falling back to copying if hard links fail on the filesystem) and copies only new files, syncing each.
3. Writes `wal.log` containing just the snapshot state, plus the `sst/00.sst` version guard.
4. Calls `backup::check` to re-read and verify every checksum in the backup before atomically renaming `<dir>.partial` to `<dir>` and syncing the parent directory.

## Live-copy replication (`src/copying.rs`, `src/datastore/follow.rs`)

A follower connects over the normal client port and sends `COPY.FOLLOW 1`, switching the socket into a framed binary stream:

```text
frame : kind u8 | length u64 | crc32 u32 | payload
```

Handshake and streaming sequence:

1. **Follower -> Leader (`h` `HELD`):** Sends its `history` ID, `next_batch`, and `FileStamp { number, size, index_crc }` for every SSTable it already owns.
2. **Leader -> Follower (`H` `HISTORY`, `T` `TOKENS`):** Confirms history compatibility via `history.json` (`History::includes`) and syncs `tokens.json`.
3. **Catch-up (`F` `FILE`*, `S` `STATE`*, `C` `COMPLETE`):** Sends only missing SSTables (verified by `FileStamp`), followed by the snapshot state chunks, and `COMPLETE` carrying the next batch number.
4. **Live tail (`N` `NUMBER`, `B` `BATCH`):** Streams every WAL batch saved on the leader in identical order with identical batch numbers. Each follower has an asynchronous queue capped at `MAX_QUEUED = 128 MiB`; if a slow follower overflows it, it disconnects and restarts from step 1.
5. **Heartbeats:** Both sides expect traffic within `SILENCE = 30 s`; leaders send `P` `PING` every `SIGN_OF_LIFE = 5 s`.

A follower sets `follows = true` and **never flushes or compacts SSTables on its own** — it replays the exact WAL entries and receives the leader's exact SSTable files, guaranteeing byte-level identity. When closing gracefully, the leader waits up to `8 s` (`SHUTDOWN_TIMEOUT`) for connected copies to acknowledge remaining batches.

### Split-brain guard (`src/datastore/history.rs`)

`history.json` stores a random 16-byte hex `name`, `follows: bool`, and `earlier: Vec<Earlier>`. If a follower is promoted (restarted without `TORTOISE_FOLLOW`), it clears `follows` and generates a new `name`. If a leader truncates a damaged tail batch on recovery, it records `{ name, until: batch }` in `earlier`. Any follower holding a conflicting history or a batch past `until` is refused cleanly instead of corrupting state.

## Anomaly testing (`src/datastore/disk.rs`, `src/datastore/anomalies.rs`)

All engine file I/O flows through `datastore::disk`. In unit tests, `disk::simulated` replaces `std::fs` with an in-memory disk that tracks synced vs unsynced writes and injects I/O failures or power cuts at every single operation in turn — verifying crash safety across flushes, compactions, WAL rewrites, branch merges, backups, and replication.

## Related docs

- [Storage format](format.md) — compatibility rules and version history.
- [Backups](backups.md) — operational guide to taking and restoring backups.
- [Keep a live copy](live-copy.md) — setting up a follower and promoting it.
- [Damaged files and upgrades](recovery.md) — recovering from disk faults.
