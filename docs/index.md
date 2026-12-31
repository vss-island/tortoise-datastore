---
layout: home

hero:
  name: Tortoise
  text: A key-value store and vector database with cheap branches
  tagline: Let an AI agent, or anyone else, try changes on all of your data. Then look at what they did, and merge it or throw it away.
  image:
    src: /tortoise.svg
    alt: A tortoise with a glowing tree of branches growing from its shell
  actions:
    - theme: brand
      text: Get started
      link: /quickstart
    - theme: alt
      text: How it works
      link: /concepts
    - theme: alt
      text: GitHub
      link: https://github.com/vss-island/tortoise-datastore

features:
  - title: Branches
    details: Making one takes the same short time for ten keys and for a billion. See what it changed, preview a merge, and settle conflicts key by key or field by field.
    link: /branches
    linkText: Work with branches
  - title: Vector search
    details: Find what is similar, filter it by attributes, and combine it with a search by words. Every branch has its own view of the vectors.
    link: /vectors
    linkText: Store and search vectors
  - title: Safe updates
    details: Agents that write to the same keys don't overwrite each other. Change one key or a thousand, only if nobody else was faster.
    link: /safe-updates
    linkText: Update safely
  - title: Durable
    details: A write is confirmed only once it is on disk. Backups run while the server does, and a second server can keep a live copy.
    link: /operations
    linkText: Run a server
---

## See it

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

## Find your way

| You want to | Read |
| --- | --- |
| Try it for ten minutes | [Quickstart](quickstart.md) |
| Understand branches, versions and vectors | [How it works](concepts.md) |
| Let two agents change the same records | [Tutorial: two agents, one set of tickets](walkthrough.md) |
| Use it from your own program | [Connect](connect.md) |
| Look up a command | [All commands](commands.md) |
| Know what an error means | [Errors and limits](errors.md) |
| Run it for others | [Run a server](operations.md) |
| Hold each agent to its own branch | [Limit access](access.md) |

## When to use something else

- **You need SQL, or joins between tables.** Tortoise only has keys, values and vectors. You can [find JSON values by a field](finding-keys.md), but not much more.
- **Your data doesn't fit on one machine.** A server holds all of its data. A second one can only [keep a copy](live-copy.md). We have tried [2 billion small rows](sizing.md#large-stores) on one.
- **You want a cache.** Keys don't expire, and every write waits for the disk.
- **You need to rely on it today.** There is no release yet.
