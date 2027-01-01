# Quickstart

In about ten minutes, you start a server, store something, change it in a branch, and search by similarity.

## 1. Start the server

You need [Rust](https://rustup.rs) 1.89 or newer and the OpenSSL development files:

- Debian or Ubuntu: `sudo apt install build-essential pkg-config libssl-dev`
- macOS: `brew install openssl@3 pkg-config`

```sh
git clone https://github.com/vss-island/tortoise-datastore
cd tortoise-datastore
cargo run --release --bin server
```

The first build takes a few minutes. After that, the server listens on `127.0.0.1:8089`, which only your own machine can reach, and keeps its files in a folder named `data`. Leave it running. Ctrl+C stops it.

If you prefer Docker, [run it in a container](operations.md#in-a-container).

## 2. Store something

Open a second terminal in the same folder, and install the command line tool:

```sh
cargo install --path . --bin tortoise
```

Store a value under a key, read it back, and list all keys that start with `user:`

```sh
tortoise SET user:1 Ada
# OK
tortoise GET user:1
# Ada
tortoise KV.SCAN PREFIX user:
# {"next":null,"items":[{"key":"user:1","value":"Ada","version":"1a2be031368-3df5cf7e"}]}
```

`OK` means that the value is on disk, not just in memory. It is still there after a crash.

> [!TIP]
> You can also run these commands in a single Python session or from a [Redis client](redis.md) on the same port `8089`.

## 3. Change it in a branch

A branch is your own view of all the data. Make one, and change the value there. `-b` says which branch a command works on:

::: code-group

```sh [CLI]
tortoise BRANCH.CREATE try-1
# OK
tortoise -b try-1 SET user:1 'Ada Lovelace'
# OK
tortoise GET user:1
# Ada
tortoise BRANCH.CHANGES try-1
# {"next":null,"changes":[{"key":"user:1","before":"Ada","after":"Ada Lovelace"}]}
tortoise BRANCH.MERGE try-1
# {"status":"MERGED","count":1}
tortoise GET user:1
# Ada Lovelace
tortoise BRANCH.DROP try-1
# OK
```

```python [Python]
import tortoise_client

store = tortoise_client.connect("tortoise://127.0.0.1:8089", text=True)
store.call("BRANCH.CREATE", "try-1")
agent = store.branch("try-1")
agent.call("SET", "user:1", "Ada Lovelace")

print(store.call("GET", "user:1"))
# Ada
print(store.call("BRANCH.CHANGES", "try-1")["changes"])
# [{'key': 'user:1', 'before': 'Ada', 'after': 'Ada Lovelace'}]
if store.call("BRANCH.MERGE", "try-1")["status"] == "MERGED":
    store.call("BRANCH.DROP", "try-1")
print(store.call("GET", "user:1"))
# Ada Lovelace
```

:::

The `GET` on `main` stays untouched until you merge. If you hadn't liked the change, you could have dropped the branch without merging it.

## 4. Search by similarity

A vector is a list of numbers that stands for the meaning of something. You usually get it from an embedding model. These have only three numbers, so that you can read them:

```sh
tortoise VADD foods VALUES 3 0.9 0.1 0.0 apple
# true
tortoise VADD foods VALUES 3 0.8 0.2 0.1 pear
# true
tortoise VADD foods VALUES 3 0.0 0.2 0.9 steak
# true
tortoise VSIM foods VALUES 3 1.0 0.1 0.0 COUNT 2
# [{"element":"apple"},{"element":"pear"}]
```

## 5. Do it from Python

The Python client is [one file](../clients/python/tortoise_client.py) without dependencies. Copy it next to your program, or start Python in the folder `clients/python`:

```python
import tortoise_client

store = tortoise_client.connect("tortoise://127.0.0.1:8089", text=True)
store.call("SET", "user:2", "Grace")
print(store.call("GET", "user:2"))
# Grace

store.call("BRANCH.CREATE", "try-2")
agent = store.branch("try-2")
agent.call("SET", "user:2", "Grace Hopper")
print(store.call("GET", "user:2"), "/", agent.call("GET", "user:2"))
# Grace / Grace Hopper
```

## Where to go next

- [How it works](concepts.md) explains keys, versions, branches and vectors in a few minutes.
- [Tutorial: two agents, one set of tickets](walkthrough.md) shows what happens when two branches change the same record.
- [Connect](connect.md) is about addresses, tokens and other languages.
- [Commands](commands.md) lists everything that you can send.
