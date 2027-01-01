# Tortoise data store

[![Documentation](https://img.shields.io/badge/docs-vsslog.dev-blue)](https://vsslog.dev/tortoise/)
[![CI status](https://github.com/vss-island/tortoise-datastore/actions/workflows/rust.yml/badge.svg?branch=main)](https://github.com/vss-island/tortoise-datastore/actions/workflows/rust.yml?query=branch%3Amain)
[![Language: Rust](https://img.shields.io/badge/language-Rust-b7410e?logo=rust&logoColor=white)](https://www.rust-lang.org)
[![License](https://img.shields.io/github/license/vss-island/tortoise-datastore)](https://github.com/vss-island/tortoise-datastore/blob/main/LICENSE)

A key-value store and vector database with cheap branches, built on a log-structured merge tree. An AI agent, or anyone else, can try changes in a branch, compare them, and then merge or drop the branch. Each branch has its own view of the vectors too, and can be searched by itself.

![main goes on while two branches change their own copies. One is merged into main, and the other is dropped.](docs/images/branches.svg)

- **[Branches](docs/branches.md)** take the same short time to make however much data there is. See what one changed, preview a merge, and settle conflicts key by key or field by field.
- **[Vector search](docs/vectors.md)** by similarity, attributes and words, also inside a branch.
- **[Safe updates](docs/safe-updates.md)** when several agents write to the same keys, for one key or many at once.
- **[Durable](docs/operations.md):** a write is confirmed only once it is on disk. Backups run while the server does, and a second server can keep a live copy.

Tortoise is work in progress and has no release yet. Commands and the way data is stored can still change, so make a [backup](docs/backups.md) before you update.

## Run it

You need [Rust](https://rustup.rs) 1.89 or newer and the OpenSSL development files:

- Debian or Ubuntu: `sudo apt install build-essential pkg-config libssl-dev`
- macOS: `brew install openssl@3 pkg-config`

Then, from a clone of [the repository](https://github.com/vss-island/tortoise-datastore):

```sh
cargo run --release --bin server
```

The server listens on `127.0.0.1:8089` for clients, and on `http://127.0.0.1:8088` for [monitoring](docs/monitoring.md). Only your own machine can reach it. It keeps its files in a folder named `data`, which it creates. Stop it with Ctrl+C.

There is also a [container](docs/operations.md#in-a-container).

## Try it

In a second terminal, install the command line tool, and store a value, read it back, list keys, and delete it:

```sh
cargo install --path . --bin tortoise
tortoise SET user:1 Ada
tortoise GET user:1
tortoise KV.SCAN PREFIX user:
tortoise DEL user:1
```

Or in Python, with a branch. The client is [one file](clients/python/tortoise_client.py) without dependencies. Copy it next to your program, or start Python in `clients/python`:

```python
import tortoise_client

store = tortoise_client.connect("tortoise://127.0.0.1:8089", text=True)
store.call("SET", "user:1", "Ada")
store.call("BRANCH.CREATE", "try-1")

agent = store.branch("try-1")
agent.call("SET", "user:1", "Ada Lovelace")
print(store.call("GET", "user:1"))  # Ada

if store.call("BRANCH.MERGE", "try-1")["status"] == "MERGED":
    store.call("BRANCH.DROP", "try-1")
print(store.call("GET", "user:1"))  # Ada Lovelace
```

For other languages, use [a Redis client](docs/redis.md), or [write a client](docs/protocol.md), which takes about 200 lines.

## Documentation

**[vss-island.github.io/tortoise-datastore](https://vss-island.github.io/tortoise-datastore/)** has everything, with a search. The same pages are in [docs](docs/index.md).

| You want to | Read |
| --- | --- |
| Try it for ten minutes | [Quickstart](docs/quickstart.md) |
| Understand branches, versions and vectors | [How it works](docs/concepts.md) |
| Let two agents change the same records | [Tutorial](docs/walkthrough.md) |
| Look up a command | [All commands](docs/commands.md) |
| Run it for others | [Run a server](docs/operations.md) |
| Explore the internals | [Architecture](docs/architecture.md) |
| Work on Tortoise itself | [Testing](docs/testing.md), [protocol](docs/protocol.md), [storage format](docs/format.md), [changes](CHANGELOG.md) |

## License

[MIT](LICENSE)
