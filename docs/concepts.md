# How it works

The ideas behind Tortoise, without the details. Each section links to the page that has them.

## Keys and values

Tortoise stores values under keys, like a large dictionary on disk. A key is text, such as `user:1`. A value is any bytes up to 4 MiB: text, JSON, an image.

Keys are sorted, so you can list all that start with the same text. That is why keys often look like paths: `ticket:1`, `ticket:2`. If the values are JSON, you can also [find keys by a field](finding-keys.md).

There are no tables and no SQL. Clients send [commands](commands.md) such as `SET`, `GET` and `KV.SCAN`.

## Branches

![main goes on while two branches change their own copies. One is merged into main, and the other is dropped.](images/branches.svg)

A branch starts out with everything that is in the branch it was made from. From then on, the two are separate: a change on one side doesn't show up on the other. There is always a branch named `main`.

Making a branch copies nothing, so it takes the same short time for ten keys and for a billion. It only stores what you change in it. A read in a branch looks at the branch's own changes first, and then at the data as it was when the branch was made:

![A branch holds only the key that it changed. All others are read from the data that it shares with main.](images/shared-data.svg)

When the work in a branch is done, there are three ways on:

- **Merge** it. All of its changes appear in the parent at the same moment.
- **Drop** it. Nothing of it remains.
- **Refresh** it. The branch takes in what is new in the parent, and goes on.

If both sides changed the same key, a merge changes nothing and lists the conflicts. You can settle them one by one, with a rule for all, or field by field for JSON. See [Branches](branches.md) and [Settle conflicts](conflicts.md).

> [!TIP]
> Not everything needs a branch. Use one for work that somebody checks before it counts, for work that may be thrown away, and for large changes that must appear all at once. For small changes, write to `main` with safe updates.

## Versions and safe updates

![Two agents read version 1 of a key. The first one to write makes version 2. The second one is refused, because it still expects version 1.](images/versions.svg)

Each write gives a key a new version. If you send the version that you read along with your change, the change only happens if nobody else was faster. So two agents can work on the same keys without overwriting each other, and without locks. This works for one key, or for up to 1,000 keys that change together. See [Safe updates](safe-updates.md).

## Vectors

Tortoise is also a vector database. You store the embedding of a text or an image as an element of a set, with attributes such as `{"status":"active"}`. Then you search for the most similar elements, and can filter them by their attributes, or also [search by words](text-search.md).

Vectors follow the same rules as keys: they are in branches, they are merged, and they can be saved in one step together with keys. See [Vector search](vectors.md).

## What is saved, and when

The answer to a write comes once the change is on disk. If the server is killed or the power fails right after that, the change is still there. Everything has a checksum, so damage to a file is noticed and never returned as data.

Under the hood, Tortoise is a log-structured merge tree: it first appends changes to a log, then writes them to sorted files, and merges these in the background. [Storage format](format.md) describes the files.

One server does all of this. A second one can [keep a live copy](live-copy.md) that answers reads and takes over if you tell it to. Data isn't spread over several servers.

> [!NOTE]
> Ready for the internals? Read the [Architecture overview](architecture.md) for system topology, `imbl::OrdMap` branching, WAL/SSTable framing, RaBitQ 4-bit vector search, and protocol multiplexing.
