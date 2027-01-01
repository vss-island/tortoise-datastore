# Architecture: Branching & 3-Way Merge

Tortoise implements Git-like branches directly inside the storage engine without copying datasets or tagging keys with branch IDs. Making or dropping a branch is $O(1)$ relative to data size, reading from a deeply nested branch has the same cost as reading from `main`, and merging produces a single atomic commit in the parent.

![Persistent copy-on-write branching with imbl::OrdMap and 3-way MergePlan pipeline](diagrams/cow-branching.excalidraw)

## Persistent data structures

All branch metadata lives in `Branches` (`src/datastore/branches.rs`), held behind `Arc<RwLock<Branches>>` inside `LsmEngine`:

- `by_id: OrdMap<BranchId, Arc<BranchData>>` — persistent map from numeric branch ID to immutable branch descriptor.
- `by_name: OrdMap<BranchName, BranchId>` — name lookup index.
- `expiring: OrdSet<(u64, BranchId)>` — sorted expiry queue polled every second by `AccessControl::drop_expired_branches`.
- `files: OrdMap<FileId, FileUse>` — reference counts tracking how many branch states (including `base` snapshots) reference each immutable SSTable. When `count` reaches `0`, the file moves to `unused` and is unlinked once active snapshot readers drop their `Arc`.

Each `BranchData` stores **two** `State` snapshots:

- `state`: the branch's live view (starts identical to parent's `state` at fork time).
- `base`: the snapshot at which the branch forked (or last merged/refreshed).

A `State` consists of:

| Field | Role |
| --- | --- |
| `files: FileList` | `Arc<Vec<Arc<DataFile>>>`, ordered oldest to newest. Immutable SSTable pointers shared across branches. |
| `recent: Recent` | `imbl::OrdMap<RecentKey, InMemory>` — records not yet flushed to an SSTable. |
| `count` / `inherited` | Total recent record count (vectors carry `VECTOR_WEIGHT = 10` so searches flush them sooner) and how many were inherited at fork time. |
| `written` | Bytes written since fork or last flush; triggers flush at `max_recent_bytes` (`64 MiB`). |
| `last_flush` | `Option<FileId>` — last SSTable flushed from `recent`; used to keep `FlushBase` deduplication cheap. |
| `newest` | Highest `u128` timestamp in `recent`. |
| `indexes` | `Arc<Vec<StoredIndex>>` — branch-local persistent field indexes. |

### Memory layout optimizations

Two targeted optimizations keep `imbl::OrdMap` cloning and structural sharing fast:

1. **Inline keys (`src/datastore/recent_key.rs`).** `RecentKey` is exactly **32 bytes**:
   - `Inline(u8, [u8; 30])` for UTF-8 keys up to `30` bytes — copied inline with zero heap allocation or atomic refcounting.
   - `Shared(Arc<str>)` for longer keys.
   Because UTF-8 preserves lexicographic order byte-for-byte, `Ord` compares raw slices directly.

2. **Grouped records (`src/datastore/branches.rs`).** When a batch writes many small records, `Grouping` packs up to `MAX_GROUP = 64` records (or `MAX_GROUP_BYTES = 4096`) into a single `Arc<[Counted]>` allocation. Each `InMemory` entry holds an `Arc<[Counted]>` plus a `u32` index. When path-copying updates an `OrdMap` node, reference-count traffic collapses onto the shared slice header instead of scattering atomic increments across dozens of heap allocations. When a branch accumulates more than `MAX_REPLACED = 8192` bytes of replaced entries in shared groups, it compacts out dead group references.

## Branch lifecycle

- **`BRANCH.CREATE`:** Allocates a new `BranchId`, clones the parent's `state: State` (two `Arc` bumps: `files` and `recent`), stores it as both `state` and `base`, and appends `Entry::Create` (plus optional `Entry::Expire`) to `wal.log`.
- **Reads in a branch:** A reader clones `Arc<BranchData>` from `Branches`. Point lookups check `state.recent` first, then walk `state.files` from newest to oldest. Because `best.timestamp >= table.max_timestamp()` short-circuits older SSTables, unchanged keys skip straight past files with no newer timestamp.
- **Writes in a branch:** Writes insert into `state.recent` (path-copying only $O(\log n)$ nodes along the root-to-key spine) and append `Entry::Write` to the WAL. Sibling and parent branches continue seeing their unchanged subtrees.
- **`BRANCH.DROP`:** Removes the branch from `by_id`/`by_name`/`expiring` and logs `Entry::Drop`. Unshared `FileUse` refcounts decrement to zero; SSTables still pinned by any other branch or snapshot stay untouched.

## Diff algorithm (`changes_until`)

Computing what a branch changed (`BRANCH.CHANGES`, merge, and refresh) uses `State::changes_until(base, start, stop)` in `src/datastore/branches.rs`:

1. **Unshared SSTables:** Finds files present in `self.files` but not `base.files`, and vice versa (`files_not_in`). Scans only those unshared files from `start`, skipping internal stored-index records (`is_entry(&key)`).
2. **Recent map diff:** Calls `base.recent.diff(&self.recent)` from `imbl::OrdMap`, which compares subtree pointers and skips every shared subtree in constant time.
3. **Deduplication & equality check:** Inserts candidate keys into a `BTreeSet<String>`, then compares `base.value(&key)` against `self.value(&key)` for each candidate. Keys that were modified and then reverted to their original bytes produce no change entry.

> [!NOTE]
> The work scales with **what changed between the two states**, not with total database size. Even on a billion-key store, diffing a branch with 1,000 edits inspects only the unshared recent nodes and SSTables written since fork.

## 3-way merge & conflict model

`MergePlan` (`src/datastore/merge.rs`) drives both `BRANCH.MERGE` and `BRANCH.REFRESH`. For each key in `branch.changes_until(base)`:

1. **Already equal (`parent == after`):** Emit `Step::Nothing`. (Note: two branches decrementing a counter from `5` to `4` produce the same value and are *not* treated as a key conflict — use `IFCURRENT` for multi-key invariants!)
2. **Explicit `RESOLVE key version SIDE`:** Verify `expected.holds(current.version())` against the parent **even if the key is no longer conflicting**. If someone modified the parent since the client inspected the conflict, return `Step::Conflict` so unseen changes are never overwritten.
3. **Fast-forward (`parent == before`):** Emit `Step::Write(branch_record)`.
4. **Conflict (`parent != before` and `parent != after`):** Enter `settle()`:
   - If `FIELDS` is set (and key does not start with `\0`, since Tortoise's internal vector/index records must stay coherent as whole objects), call `fields::combine(base, branch, parent, on_conflict)`.
   - Otherwise apply `OnConflict::Fail` (return `Conflict`), `OnConflict::UseParent` (`Step::Nothing`), or `OnConflict::UseBranch` (`Step::Write`).

### Field-by-field JSON merging (`src/datastore/fields.rs`)

`fields::combine` parses `base`, `branch`, and `parent` using `serde_json::value::RawValue` so numbers, formatting, and whitespace are preserved verbatim without float round-trip distortion:

- Recurses into nested JSON objects up to `MAX_DEPTH = 32`.
- Rejects objects with **duplicate field names** (`"a field is repeated"`), returning `Combined::No` (whole-value fallback).
- Compares JSON arrays and primitives by raw value; two sides changing the same list or scalar field conflict.
- Falls back to whole-value conflict handling if the merged JSON would exceed `MAX_VALUE_LEN` (`4 MiB`).

### Offloaded large merges & `recheck`

To avoid blocking other writers during large merges:

- Merges with `<= max_quick_merge` (`1,000`) keys and small average size run directly on the writer thread.
- Larger merges spawn a background planning worker (bounded by `MAX_PLANS = 2`) that computes `MergePlan` against a snapshot of `branch`, `base`, and `parent`.
- When the finished plan returns via `Command::Planned`, the writer thread calls `plan.recheck()` **only** for keys modified in the branch or parent while the worker was running, updates `stored_index::changes` via `plan.update_indexes(parent)`, checks `if_current` (failing with `Merged::Outdated` if any non-index key in `parent` diverged from `base`), and commits the entire merge as a single `Entry::Merge` WAL batch.

## Optimistic concurrency (`Version`)

Every key write assigns a monotonically increasing `u128` timestamp within the branch. `Version` (`src/datastore/update.rs`) formats as:

```text
{timestamp:x}-{crc32(value):08x}
```

The CRC32 suffix disambiguates versions imported from another branch that happened to share the same timestamp. `KV.SET`, `KV.DEL`, and `KV.UPDATE` evaluate `Expected::{Missing, Exists, Version}` atomically on the writer thread against up to `MAX_KEYS = 1000` keys per batch.

## Related docs

- [Branches](branches.md) — user guide to branch workflows and expiry.
- [Settle conflicts](conflicts.md) — choosing between `FIELDS`, `ONCONFLICT`, `RESOLVE`, and `IFCURRENT`.
- [Safe updates](safe-updates.md) — optimistic locking with versions.
