# Architecture: Protocols, Auth & Change Watching

Tortoise serves both its own multiplexed binary protocol and Redis RESP2/RESP3 on a single TCP/TLS port (`:8089`), exposes HTTP monitoring on a second port (`:8088`), enforces branch-scoped token permissions via a central `Caller` type, and delivers low-latency change notifications from an in-memory `ChangeLog`.

![Single-port protocol detection, AccessControl scoping, HTTP monitoring, and ChangeLog waiters](diagrams/protocol-and-watch.excalidraw)

## Single-port protocol auto-detection (`src/server/mod.rs`)

When `Server::run` accepts a socket (up to `MAX_CONNECTIONS = 10,000`, capped at half the OS open-file limit so SSTable reads always keep file descriptors), it enables `TCP_NODELAY`, sets a `300 s` TCP keepalive, completes the optional OpenSSL TLS handshake (`TLS_TIMEOUT = 10 s`), and calls `talk()`.

`talk()` reads the first chunk and inspects the very first byte:

- If `native::GREETING.starts_with(&[first])` (Tortoise's greeting is `b"tortoise/1\n"`, starting with `'t'`), the connection hands off to `native::Connection`.
- Otherwise, it hands off to `resp::Connection` (Redis commands start with `*` for arrays or an inline ASCII command).

Both protocols share the exact same command registry (`commands::COMMANDS`, 42 commands), `Context`, `AccessControl`, and `LsmEngine`.

## Native vs RESP connection engines

| Aspect | `native::Connection` (`src/native/`) | `resp::Connection` (`src/resp/`) |
| --- | --- | --- |
| Wire greeting | `tortoise/1\n` (both sides send immediately) | None (RESP2/RESP3 auto-negotiated) |
| Branch selection | Explicit per request (`string branch` field) | Per connection (`SELECT` / `HELLO` / auth user) |
| Request ordering | Out-of-order with `u32` request IDs | Strictly in-order pipelining |
| Concurrency / client | `MAX_WORK = 16` in-flight pieces | Sequential with batching |
| Coalescing | Up to `MAX_TOGETHER = 128` reads or writes batched | Up to `MAX_TOGETHER = 128` reads or writes batched |
| Waiting `KV.CHANGES` | Up to `MAX_WAITING = 100` concurrent waiters (exempt from `MAX_WORK`) | Blocks the sequential pipeline until answered |
| Extra control cmds | `AUTH`, `PING`, `COPY.FOLLOW` | Standard Redis connection/auth/tx commands |
| Error safety flag | Explicit `unchanged` byte (`1` = safe to retry) | Error prefix string |

Both connections flush output once `MAX_UNSENT = 64 KiB` accumulates so pipelined throughput stays high without delaying small interactive replies.

## Backpressure & overload protection

Memory is bounded by global Tokio semaphores inside `Shared` (`src/commands/mod.rs`) and `Limits` (`src/limits.rs`):

- **`Limits::requests` (`TORTOISE_MAX_REQUESTS`, default `1024`):** Concurrent active commands. Excess commands fail immediately with `BUSY`.
- **`Shared::arriving` (`MAX_ARRIVING_BYTES = 256 MiB`):** Permits reserved for large incoming command payloads and responses (`MAX_UNCOUNTED_BYTES = 16 KiB` per client).
- **`Shared::transactions` (`MAX_TRANSACTION_BYTES = 128 MiB`):** Memory budget for open Redis `MULTI`/`EXEC` transactions.
- **`Shared::unread` (`MAX_UNREAD_BYTES = 256 MiB`):** Shared buffer cap for finished native answers not yet read by slow clients (each client gets `MAX_UNCOUNTED_ANSWERS = 16 MiB` free before contending on the global pool).
- **`Shared::searches` & `Shared::comparisons` (`Turns`):** Each permits at most `available_parallelism()` concurrent scans/diffs, with a waiting queue of `64 × cores`. Beyond that, requests return `BUSY` immediately.
- **Timeouts:** `COMMAND_TIMEOUT = 30 s` to finish sending a command; `TOKEN_TIMEOUT = 10 s` to authenticate when auth is enabled.

## HTTP monitoring server (`src/routes.rs`, `src/server/metrics.rs`)

An Actix Web server listens separately on `TORTOISE_MONITORING_ADDR` (default `127.0.0.1:8088`, `MAX_HTTP_CONNECTIONS = 1000`, `HTTP_REQUEST_TIMEOUT = 1 s`) so Prometheus scraping and liveness probes stay responsive even when the client port is saturated:

- **`GET /`:** Plain-text identity banner (`"Tortoise data store"`).
- **`GET /health`:** Always unauthenticated. Returns `200 ok` if `engine.is_writable()`, or `503 Service Unavailable` if the WAL failed and the server needs a restart.
- **`GET /metrics`:** Prometheus text format combining engine metrics and `ServerMetrics` (command counts by `command` and `result`, latency histograms, active connections, replication lag `tortoise_copy_behind_seconds`, follower silence `tortoise_following_silence_seconds`). When tokens are enabled, requires `Authorization: Bearer <token>` with `Scope::EveryBranch` (`*`) and `Access::Read`.

## Authentication, scoping & revocation (`src/auth.rs`)

Every command and `/metrics` handler accesses `LsmEngine` exclusively through a `Caller`, guaranteeing no code path can forget a permission check.

- **Storage:** `tokens.json` maps token IDs to `Grant { scope, access, created_at, expires_at, secret_hash }`. Secrets start with `tortoise_` and are stored only as `SHA-256` hex digests (secrets are high-entropy random tokens, verified with constant-time `openssl::memcmp`).
- **Admin token:** Passed via `TORTOISE_ADMIN_TOKEN` (at least `20` printable ASCII chars); its SHA-256 hash lives only in memory.
- **Scopes & access levels:**
  - `Scope::Branch(name)` with `Access::Read` or `Access::Write` — confined to that branch; cannot merge, refresh, create, drop, or expire branches.
  - `Scope::EveryBranch` (`*`) with `Access::Read` — reads all branches, lists branches, previews merges, scrapes `/metrics`.
  - `Scope::EveryBranch` (`*`) with `Access::Write` — everything except `TOKEN.*` management.
- **Safe revocation:** Each `Grant` holds an in-memory `in_use: Arc<tokio::sync::RwLock<()>>`. Active commands hold a read lock; `TOKEN.REVOKE` and `BRANCH.DROP` acquire the write lock so revocation never races with an in-flight write.
- **Branch expiry loop:** `AccessControl::drop_expired_branches` polls `engine.expired(now, ...)` every `EXPIRY_INTERVAL = 1 s` (backing off to `60 s` on disk errors), revokes tokens scoped to expired branches first, and drops expired branches in batches of up to `1,000`.
- **Network safety check (`check_exposure`):** At startup, `server.rs` refuses to bind non-loopback addresses without `TORTOISE_ADMIN_TOKEN` unless `TORTOISE_ALLOW_NO_AUTH=1` is explicitly set.

## Change watching (`src/datastore/change_log.rs`)

`KV.CHANGES` delivers push-style notifications without polling or persistent queue overhead:

- **Lazy activation:** `ChangeLog` starts disabled (`on: false`) and consumes zero memory or writer CPU until the first client requests a position.
- **Run-scoped positions:** Positions format as `{run}-{number}` where `run` is a random hex string generated at startup. After a restart or on another server, any old position immediately returns `OLDPOSITION`.
- **Bounded memory:** All branches share a `MAX_BYTES = 16 MiB` cap (`OVERHEAD = 64` bytes per key). A single write or merge changing more than `MAX_ENTRY_BYTES = 4 MiB` of keys collapses to `Changed::Everything`, forcing watchers to re-scan once (`OLDPOSITION`).
- **Prefix-indexed `Waiters`:** Waiting clients register a `oneshot::Sender<u64>` inside a `BTreeMap<String, BTreeMap<u64, Waiter>>` keyed by prefix. On a key mutation, `Waiters::take` walks only matching prefixes via range lookups instead of scanning all waiting clients.
- **Zero-miss ordering:** The writer appends changed keys to `ChangeLog` **after** swapping `Arc<RwLock<Branches>>` (so reads already see them) and **before** sending `OK` to the writer client. A client that reads a position first and then scans will never miss a subsequent update (though it may observe a duplicate it already read).
- **Exempt from overload:** Waiting `KV.CHANGES` calls release their request slot while sleeping (`MAX_WAIT = 1 hour`), so idle watchers never exhaust `TORTOISE_MAX_REQUESTS`.

## Related docs

- [Protocol](protocol.md) — complete wire-format specification and design rationale.
- [Use a Redis client](redis.md) — RESP compatibility notes.
- [Limit access](access.md) — creating and revoking tokens.
- [Hear about changes](watching.md) — Python watcher recipe and `OLDPOSITION` handling.
- [Monitoring](monitoring.md) — Prometheus metrics and alerting guide.
