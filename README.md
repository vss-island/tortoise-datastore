# Tortoise data store

A key-value store and vector database with cheap branches, for the clients of Redis, built on a log-structured merge tree. An AI agent, or anyone else, can try changes in a branch, compare them, and then merge or drop the branch. Each branch has its own view of the vectors too, and can be searched by itself.

- **[Branches](docs/branches.md)** take the same short time to make however much data there is. See what one changed, preview a merge, and settle conflicts key by key or field by field.
- **[Vector search](docs/vectors.md)** by similarity, attributes and words, with the commands of Redis' vector sets.
- **[Safe updates](docs/safe-updates.md)** when several agents write to the same keys, for one key or many at once.
- **[Durable](docs/recovery.md):** a write is confirmed only once it is on disk. Backups run while the server does, and a second server can keep a live copy.

Tortoise is work in progress and has no release yet. Commands and the way data is stored can still change, so make a [backup](docs/recovery.md#back-up-and-restore) before you update.

## Run it

You need [Rust](https://rustup.rs) 1.89 or newer and the OpenSSL development files:

- Debian or Ubuntu: `sudo apt install build-essential pkg-config libssl-dev`
- macOS: `brew install openssl@3 pkg-config`

Then, from a clone of this repository:

```sh
cargo run --release --bin server
```

The server listens on `127.0.0.1:8089` for clients, and on `http://127.0.0.1:8088` for [monitoring](docs/operations.md#health-and-metrics). Only your own machine can reach it. It keeps its files in a folder named `data`, which it creates. Stop it with Ctrl+C.

There is also a [container](docs/operations.md#in-a-container).

## Try it

Tortoise speaks the protocol of Redis, so clients for Redis work in any language. With `redis-cli`, store a value, read it back, list keys, and delete it:

```sh
redis-cli -p 8089 SET user:1 Ada
redis-cli -p 8089 GET user:1
redis-cli -p 8089 KV.SCAN PREFIX user:
redis-cli -p 8089 DEL user:1
```

Or in Python, with a branch. This needs `pip install redis`:

```python
import redis

store = redis.from_url("redis://127.0.0.1:8089", decode_responses=True)
store.set("user:1", "Ada")
store.execute_command("BRANCH.CREATE", "try-1")

agent = redis.from_url("redis://try-1:x@127.0.0.1:8089", decode_responses=True)
agent.set("user:1", "Ada Lovelace")
print(store.get("user:1"))  # Ada

if store.execute_command("BRANCH.MERGE", "try-1")[0] == "MERGED":
    store.execute_command("BRANCH.DROP", "try-1")
print(store.get("user:1"))  # Ada Lovelace
```

The user in the address, here `try-1`, is the branch that commands work on. The `x` stands for a password, which can be anything as long as the server has [no tokens](docs/access.md). Don't leave it out: some clients then [write to `main`](docs/commands.md#connect) without saying so.

Next, [let two agents work on the same data](docs/walkthrough.md). It shows most of what branches can do.

## Documentation

**Use it**

| Page | What it is for |
| --- | --- |
| [Walkthrough](docs/walkthrough.md) | Two agents change the same records in branches, and you bring their work together. |
| [Commands](docs/commands.md) | Every command and its answer, errors, limits, and how to connect. |
| [Branches](docs/branches.md) | Previews, conflicts, refreshes, and branches that expire. |
| [Safe updates](docs/safe-updates.md) | Change keys only if nobody else did. |
| [Vectors](docs/vectors.md) | Store embeddings, and search them by similarity, attributes and words. |
| [Find keys and hear about changes](docs/finding-keys.md) | Look up JSON values by a field, and wait until something changes. |

**Run it**

| Page | What it is for |
| --- | --- |
| [Operations](docs/operations.md) | Settings, TLS, containers, metrics, overload and disk space. |
| [Limit access](docs/access.md) | A token for each agent, for its own branch only. |
| [Backups, live copies and recovery](docs/recovery.md) | Restore a store, take over from a failed server, and handle damaged files. |

**Work on it**

| Page | What it is for |
| --- | --- |
| [Testing](docs/testing.md) | Run the tests, the checks for pull requests, and what to do before a release. |
| [Storage format](docs/format.md) | What is in the data folder, and the rules for changing it. |
| [Changes](CHANGELOG.md) | What the first release will have, and how to publish it. |
