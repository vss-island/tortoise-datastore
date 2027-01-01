# Architecture: Vectors, BM25 & Field Indexes

Tortoise avoids maintaining separate, mutable index structures that would have to be branched and merged independently. Instead, **every derived cache (4-bit vector codes, word counts, and lazy JSON field indexes) attaches to immutable `256 KiB` SSTable parts (`PART_SIZE`).** Because SSTables never mutate, any cached part is immediately valid across every branch and after every merge.

![Vector RaBitQ pipeline, BM25/RRF hybrid search, and lazy vs stored JSON field indexes](diagrams/search-indexes.excalidraw)

## Vector storage & branch isolation (`src/datastore/vectors/`)

Vectors are stored as ordinary KV records with a leading NUL byte (`Key::RESERVED`), so snapshots, merges, backups, transactions, and replication treat them identically to user keys:

```text
\0s{set}                        {"generation":1,"shape":{"dimensions":768,"distance":"cosine"}}
\0v{set}\0{gen}:{dim}:{dist}\0{elem}   "VEC1", count u32, count * f32 (LE), JSON attributes
```

- **Generations prevent merge resurrection:** When a set is dropped, its `\0s{set}` definition record remains (without a `shape`) so recreating the set assigns a **random** generation number (the first creation always uses generation `1` so two branches creating the same set merge cleanly). Vectors left over from a dropped branch's older generation never leak into a newly created set of the same name.
- **Per-element merges:** Because each element is its own KV key, merging two branches that added different vectors merges cleanly with zero index rebuilding.
- **Distance metrics:** `COSINE` (normalized to unit direction), `DOT` (inner product), and `EUCLIDEAN` (negated L2 distance internally so higher scores always rank better).

## 4-bit RaBitQ quantization & exact reranking (`code.rs`, `search.rs`)

Instead of an approximate graph like HNSW (which complicates branching, filtering, and deletion), Tortoise performs an exact-recall scan over all vectors in the set, accelerated by **RaBitQ 4-bit quantization** (for dimensions `> MAX_EXACT = 128`) and multi-core parallelism:

::: steps

1. **Deterministic random rotation (`Turn::new`).** Vectors are padded to a multiple of `LANES = 64` and passed through `ROUNDS = 3` rounds of random sign-flipping (seeded deterministically from padded length) plus a fast Walsh-Hadamard transform (`mix`). Rotation preserves lengths and angles while spreading energy evenly across coordinates so values become approximately normally distributed.
2. **4-bit encoding (`Turn::encode`).** Each rotated coordinate is quantized to 16 levels (`0..15`, centered at `MIDDLE = 7.5`, step `STEP = 0.335`) and packed two nibbles per byte (`CODE_LANES = 32` bytes per 64 floats). Alongside the code, each vector stores a compact `Fit { scale, deviation }` summarizing its quantization error.
3. **Query quantization (`Turn::query`).** The query vector undergoes the same rotation and is quantized to `i8` (`-127..127`) with its own rounding `deviation`.
4. **AVX2 SIMD scan (`product_avx2`).** On `x86_64` with AVX2, `i8 × u4` dot products run ~10× faster than scalar code. Each estimate yields a tight confidence interval with `DEVIATIONS = 5.0` standard deviations (plus `ROUNDING = 1e-5`):

$$\hat{c} = \left(p - 7.5 \cdot \sum q_i\right) \cdot \text{step} \cdot \text{scale}, \qquad \epsilon = 5 \cdot (\sigma_{\text{fit}} + \sigma_{\text{query}}) + 10^{-5}$$

5. **Exact reranking.** Any vector whose upper bound `estimate + margin` can still beat the current top-`COUNT` threshold is added to `candidates`, sorted best-first, and re-scored using its exact stored `f32` vector. The probability of missing a true top-`COUNT` vector is below $10^{-6}$, and every returned score is exact.

:::

> [!NOTE]
> Vectors with `<= 128` dimensions skip quantization (`MAX_EXACT = 128`) and stay stored as exact `f32` values in `PartCache`, because short codes save little memory and produce wider error bounds.

### Attribute filter VM (`filter.rs`, `packed.rs`)

When `FILTER` is supplied, Redis-compatible expressions (`==`, `!=`, `<`, `<=`, `>`, `>=`, `in`, `and`, `or`, `not`, arithmetic, parentheses; `MAX_LEN = 8 KiB`, `MAX_DEPTH = 100`) compile to a flat postfix bytecode (`Vec<Step>`).

To avoid reparsing JSON for every vector during scans, `PartCache` pre-packs each vector's attributes into a compact binary layout (`Packed`): field names become `u8` dictionary IDs, followed by a type tag (`NULL`, `NUMBER`, `TEXT`, `LIST`, `OBJECT`). Attributes larger than `1024` bytes are left out of `Packed` and parsed from JSON on demand.

### Caching & parallelism (`cache.rs`)

- **Shared budget:** `PartCache` holds decoded vectors, codes, `Packed` attributes, and word counts up to `TORTOISE_VECTOR_MEMORY_MB` (default `1024 MiB`). Word indexes are capped at `1/4` of that budget (`WORDS_SHARE = 4`).
- **Idle eviction:** Parts unused for `IDLE = 60 s` are eligible for eviction, swept every second.
- **Core scheduling:** Searches acquire a slot from `Shared::searches` (`Turns`, max waiting = `64 × cores`) and parallelize across threads in chunks of `PARTS_IN_TURN = 8` parts (or `RECENT_AT_ONCE = 256` recent records) so large sets saturate available cores without starving other requests.
- **Cancellation:** Every batch checks `stop: &AtomicBool`; disconnecting a client cancels its scan immediately.

## Full-text & hybrid search (`src/datastore/vectors/words.rs`)

`VEC.SEARCH` supports keyword search alone or combined with vector similarity, requiring **no write-time index maintenance**:

- **Tokenization (`each_word`):** ASCII alphanumeric tokens are lowercased in a fast byte loop (`LOWER[256]`). Chinese and Japanese characters (`Hiragana`, `Katakana`, CJK Unified Ideographs) each emit as an individual token. Queries accept up to `Words::MAX = 256` unique words in an open-addressed hash table (`SLOTS = 1024`).
- **Lazy per-part word tables (`PartWords`):** The first search targeting an attribute tokenizes each `256 KiB` SSTable part and caches the counts in `PartCache` (up to `1/4` of `TORTOISE_VECTOR_MEMORY_MB`). If the budget is full, and for un-flushed recent records, words are tokenized on the fly.
- **Okapi BM25:** Element term frequencies are capped at `MAX_REPEATS = 255` (`u8`). Parameters use standard defaults `REPEATS = 1.2` ($k_1$) and `LENGTH = 0.75` ($b$). When a `FILTER` is present, document counts and average lengths are computed over the *filtered* subset only.

$$\text{BM25}(d, q) = \sum_{t \in q} \text{IDF}(t) \cdot \frac{f_{t,d}\,(k_1 + 1)}{f_{t,d} + k_1 \left(1 - b + b \cdot \frac{|d|}{\text{avgdl}}\right)}$$

- **Reciprocal Rank Fusion (RRF):** In hybrid mode, vector search and BM25 each rank up to `max(100, 4 × COUNT)` candidates independently, then combine ranks using `RANK_OFFSET = 60.0`:

$$\text{RRF}(d) = \sum_{r \in \{\text{vec},\,\text{text}\}} \frac{1}{60 + \text{rank}_r(d)}$$

## JSON field indexes (`index.rs` & `stored_index.rs`)

Tortoise offers two complementary ways to accelerate `KV.SCAN ... WHERE field value` on top-level JSON fields (strings, string lists, integers, and booleans):

| Property | Lazy `IndexCache` (`index.rs`) | Persistent `StoredIndex` (`stored_index.rs`) |
| --- | --- | --- |
| Write overhead | **Zero** | Updates index records in same WAL batch |
| Persistence | In-memory only (rebuilt on first scan after restart) | Stored in `wal.log` & `sst/N.sst` as `\0i...` keys |
| Memory budget | `64 MiB` total (2-gen `recent`/`old` eviction) | Only active SST blocks cached in `BlockCache` |
| Data layout | Sorted `[(crc32(text), block_id)]` per `256 KiB` part | `\0i{id}\0{crc32:08x}{key}` (or `\0i{id}\0*{key}` overflow) |
| Branch behavior | Automatically shared across every branch | Owned by one branch; copied at fork; never merged directly |
| Limit | Any number of fields (LRU-like rotation) | `MAX_INDEXES = 16` per branch |

### Stored index lifecycle & overflow safety

A `StoredIndex` moves through three states recorded in `Entry::Indexes`:

1. **`Stage::Building(token)`:** Every new write updates the index immediately while a background job backfills existing records in steps (`INDEX_STEP = 1000` records / `4 MiB`). Scans do **not** use the index yet.
2. **`Stage::Ready`:** Once backfilling completes, matching `KV.SCAN WHERE` queries inside the index's prefix read directly from its records, verifying each candidate against the live record value.
3. **`Stage::Dropping(token)`:** Queries stop using the index immediately while its `\0i{id}\0...` records are deleted in background steps.

Random `u64` stage tokens ensure only the latest builder/dropper can advance an interrupted operation.

To stop a single massive JSON array write from amplifying into gigabytes of index records, each value caps individual entries at `MAX_TEXTS = 100` unique texts, and each write shares a `Budget` (`10,000` records / `4 MiB` plus `8` per key). When exceeded, the key receives a single wildcard marker `\0i{id}\0*{key}` that lookups for any text also inspect.

Because stored index records are branch-local and never merged directly, `MergePlan::update_indexes` recomputes index mutations for the *parent's* indexes when a merge commits.

## Related docs

- [Vector search](vectors.md) — user guide, scores, and benchmarks.
- [Search by words](text-search.md) — BM25 and hybrid search guide.
- [Find keys by a field](finding-keys.md) — when to rely on lazy vs stored indexes.
