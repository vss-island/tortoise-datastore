# Tortoise

A key-value store and vector database with cheap branches. Let an AI agent, or anyone else, try changes on all of your data. Then look at what they did, and merge it or throw it away.

<p align="center"><img src="images/tortoise.svg" alt="A tortoise with a glowing tree of branches growing from its shell" width="400"></p>

```python
import tortoise_client

store = tortoise_client.connect("tortoise://127.0.0.1:8089", text=True)
store.call("SET", "user:1", "Ada")

store.call("BRANCH.CREATE", "try-1")
agent = store.branch("try-1")
agent.call("SET", "user:1", "Ada Lovelace")

print(store.call("GET", "user:1"))
# Ada
print(store.call("BRANCH.CHANGES", "try-1")["changes"])
# [{'key': 'user:1', 'before': 'Ada', 'after': 'Ada Lovelace'}]
print(store.call("BRANCH.MERGE", "try-1"))
# {'status': 'MERGED', 'count': 1}
```

> [!IMPORTANT]
> Tortoise is work in progress and has no release yet. Commands and the way data is stored can still change, so make a [backup](backups.md) before you update.

## What it does

![How Tortoise works: clients connect over native binary or RESP to a single-node server with branching SSTables, vector and BM25 search, backups, and live copy](diagrams/how-it-works.excalidraw)

::: cards

- [Branches](branches.md) Constant-time forks sharing immutable data. Preview merges, inspect diffs, and settle conflicts key by key or field by field.
- [Vector & word search](vectors.md) Exact-recall similarity search with RaBitQ 4-bit codes, attribute filters, and BM25 hybrid search — isolated per branch.
- [Safe updates](safe-updates.md) Optimistic version checks prevent lost updates across concurrent agents for one key or up to 1,000 keys together.
- [Durable & replicable](operations.md) Writes confirm only after WAL sync. Online hard-linked backups and streaming live-copy followers run without pauses.

:::

## Find your way

::: cards

- [Quickstart](quickstart.md) Try Tortoise in ten minutes with the CLI, branches, vectors, and Python.
- [How it works](concepts.md) Understand keys, versions, branches, and vectors without the internals.
- [Architecture deep dives](architecture.md) System topology, `imbl::OrdMap` branching, WAL/SSTable layout, RaBitQ, and protocols.
- [Tutorial: two agents](walkthrough.md) Walk through two agents editing and merging the same ticket records.
- [Connect](connect.md) Addresses, tokens, CLI flags, Python, Rust, and Redis clients.
- [All commands](commands.md) Full command reference with examples and pagination rules.
- [Errors and limits](errors.md) Error codes, retry safety, and hard server limits.
- [Run a server](operations.md) Deployment, TLS, access tokens, monitoring, backups, and live copies.
- [Limit access](access.md) Confine each agent to its own branch with scoped tokens.

:::

See [what changed](../CHANGELOG.md) for recent updates.

## When to use something else

- **You need SQL, or joins between tables.** Tortoise only has keys, values and vectors. You can [find JSON values by a field](finding-keys.md), but not much more.
- **Your data doesn't fit on one machine.** A server holds all of its data. A second one can only [keep a copy](live-copy.md). We have tried [2 billion small rows](sizing.md#large-stores) on one.
- **You want a cache.** Keys don't expire, and every write waits for the disk.
- **You need to rely on it today.** There is no release yet.
