# Use a Redis client

Tortoise also understands the protocol of Redis (RESP, versions 2 and 3), on the same port as [its own](protocol.md). So clients for Redis work, in any language. That is useful where there is no client for Tortoise yet, which is anywhere but [the command line](commands.md#from-the-command-line), [Python](commands.md#from-python) and [Rust](../src/client.rs).

Tortoise is not a replacement for Redis: it has few of its commands, and keeps everything on disk. All of [its commands](commands.md) work with these clients. This page is about what is different.

## Connect

A connection works on one branch, and the address says on which:

| Address | For |
| --- | --- |
| `redis://127.0.0.1:8089` | The branch `main`. |
| `redis://try-1:x@127.0.0.1:8089` | The branch `try-1`. |
| `redis://:{token}@127.0.0.1:8089` | A server with [tokens](access.md). The branch that the token is limited to, or else `main`. |
| `redis://try-1:{token}@127.0.0.1:8089` | The branch `try-1`, with a token. |
| `rediss://...` | A server with [TLS](operations.md#tls). |

**Always put a password next to the branch.** Without tokens, any text does, like the `x` above. If there is none, go-redis and node-redis connect without naming the branch, and their commands silently work on `main`. The server can't notice that. `redis-cli` gets an error. redis-py and ioredis do name the branch. To check, write a key and look for it in `BRANCH.CHANGES try-1`. If the branch is gone, for example because it expired, connecting fails, and nothing works on that connection until a login succeeds.

The user `default` stands for no branch, because clients send it if they have only a password. That is why no branch can have that name.

`BRANCH.USE name` switches the branch of an open connection. Clients with a pool of connections, like redis-py, may send the next command over another one, so with those put the branch into the address.

## Send commands

Commands with a dot in their name have no method in these clients. Send them with the method for any command, such as `execute_command` in redis-py:

```python
import redis

store = redis.from_url("redis://127.0.0.1:8089", decode_responses=True, socket_timeout=120)
store.set("user:1", "Ada")
print(store.execute_command("KV.GET", "user:1"))
# ['Ada', '1a2be031368-3df5cf7e']
```

**Commands that take long.** Some clients stop waiting after a few seconds, and redis-py 8 does so after 5. Raise that, as above, for `KV.CHANGES` with `WAIT`, `BACKUP.CREATE`, `INDEX.CREATE`, and for merging or comparing large branches.

**Answers** have the same content as in [Commands](commands.md), in the types that Redis has:

- Where that page has named fields, these clients get a list with the values alone, in the same order. So a page of `KV.SCAN` is `[next, [[key, value, version], ...]]`, and a merge is `['MERGED', 2]`.
- `BACKUP.CREATE`, `TOKEN.CREATE`, `TOKEN.LIST` and `VINFO` do have names, as a map, or in version 2 as a list of names and values in turn.
- `VSIM` and `VEC.SEARCH` answer as in Redis: a list of the elements. If you asked for scores or attributes, they are behind each element in version 2, and version 3 has a map from each element to them. If nothing was found, it is always an empty list.
- True and false are 1 and 0 in version 2, and booleans in version 3.

## Commands for these clients only

| Command | Notes |
| --- | --- |
| `BRANCH.USE name` | See [above](#connect). |
| `MULTI`, `EXEC`, `DISCARD`, `WATCH`, `UNWATCH` | [Transactions](#transactions). |
| `AUTH`, `HELLO`, `PING`, `ECHO`, `SELECT 0`, `RESET`, `QUIT`, `INFO`, `CLIENT`, `COMMAND` | As far as clients need them to connect. |

## What Redis does differently

- `SET` only has the options `NX` and `XX`. Keys don't expire.
- Every write is answered once it is saved to disk.
- Any other command or option is an error, never ignored. So there is no `INCR`, `EXPIRE` or `KEYS`, and there are no hashes, lists or sets. Store JSON instead, change it with [`KV.SET ... IFVERSION`](safe-updates.md), and list keys with `KV.SCAN`.

### Transactions

`MULTI` can have [the same commands](commands.md#several-commands-together) as one request of Tortoise's own protocol, and some of them only if none writes. So `KV.SET`, `KV.DEL` and `KV.UPDATE` are refused. If any command in a transaction is refused, none of them runs. A watched key that didn't exist, and was made and deleted again, counts as unchanged.

`MULTI` and `WATCH` prevent the same problems as [safe updates](safe-updates.md), and many clients have helpers for them. `KV.UPDATE` needs only one step, and doesn't depend on the connection.

To add a vector only if nothing similar is there, let everyone who adds one also write to the same ordinary key. `WATCH` that key, search, and then add the vector and write to the key in `MULTI`.

### Errors

These come in addition to [the others](commands.md#errors):

| Error | Meaning |
| --- | --- |
| `EXECABORT` | A command in the transaction was refused, so nothing was changed. |
| `NOPROTO` | `HELLO` asked for a version of the protocol other than 2 or 3. |

`NOAUTH` also follows a login that failed on a server without tokens.

### Vectors

The commands that start with `V` and have no dot are those of [Redis' vector sets](https://redis.io/docs/latest/develop/data-types/vector-sets/), so clients that have methods for them can use those:

```python
facts = store.vset()
facts.vadd("facts", [0.1, 0.9, 0.2], "fact-1", attributes={"status": "active"})
facts.vsim("facts", [0.2, 0.8, 0.1], with_scores=True, count=5, filter='.status == "active"')
```

- Redis only compares by cosine, so it has no `VEC.CREATE`. It has no `VEC.SEARCH` either, but `FT.HYBRID`, which works on an index of keys.
- Every search looks at all vectors of the set, so it finds the best ones ([almost certainly](vectors.md#speed-and-memory)). Redis only finds most of them, but is faster in large sets. The options `EF`, `M`, `CAS`, `FILTER-EF`, `TRUTH` and `NOTHREAD` only matter for the way Redis searches, so they change nothing here.
- Vectors are stored as they are, and Redis rounds them by default. Scores can therefore differ slightly. `NOQUANT` is accepted, and `Q8`, `BIN`, `REDUCE` and `VEMB` with `RAW` are errors.
- Sets have names of their own, apart from the keys. `GET`, `SET`, `EXISTS`, `DEL` and `WATCH` don't work on them, so delete a set with `VEC.DROP`. A set stays when its last vector is removed.
- Names of elements must be UTF-8 text, attributes a JSON object, and numbers finite.
- `VLINKS` and `VRANDMEMBER` don't exist.
