# Commands

- [Connect](#connect)
- [Commands that Redis has too](#commands-that-redis-has-too)
- [Tortoise's own commands](#tortoises-own-commands): [keys](#keys), [branches](#branches), [vectors](#vectors), [indexes](#indexes), [tokens and backups](#tokens-and-backups)
- [Pages](#pages)
- [Errors](#errors)
- [Limits](#limits)

## Connect

Tortoise speaks the protocol of Redis (RESP, versions 2 and 3), by default on port 8089. The address says what a client works on:

| Address | For |
| --- | --- |
| `redis://127.0.0.1:8089` | The branch `main`. |
| `redis://try-1:x@127.0.0.1:8089` | The branch `try-1`. |
| `redis://:{token}@127.0.0.1:8089` | A server with [tokens](access.md). The branch that the token is limited to, or else `main`. |
| `redis://try-1:{token}@127.0.0.1:8089` | The branch `try-1`, with a token. |
| `rediss://...` | A server with [TLS](operations.md#tls). |

**Always put a password next to the branch.** Without tokens, any text does, like the `x` above. If there is none, go-redis and node-redis connect without naming the branch, and their commands silently work on `main`. The server can't notice that. `redis-cli` gets an error. redis-py and ioredis do name the branch. To check, write a key and look for it in `BRANCH.CHANGES try-1`. If the branch is gone, for example because it expired, connecting fails, and nothing works on that connection until a login succeeds.

The user `default` stands for no branch, because clients send it if they have only a password.

`BRANCH.USE` switches the branch of an open connection. Clients with a pool of connections, like redis-py, may send the next command over another one, so with those put the branch into the address.

Tortoise's own commands have a dot in their name. Send them with the method for any command, such as `execute_command` in redis-py.

**Commands that take long.** Some clients stop waiting after a few seconds, and redis-py 8 does so after 5. Raise that for `KV.CHANGES` with `WAIT`, `BACKUP.CREATE`, `INDEX.CREATE`, and for merging or comparing large branches:

```python
store = redis.from_url("redis://127.0.0.1:8089", decode_responses=True, socket_timeout=120)
```

**Many commands.** A connection can send many commands without waiting for each answer, which is much faster than one at a time. Clients call that a pipeline.

## Commands that Redis has too

| Command | Notes |
| --- | --- |
| `GET`, `MGET`, `EXISTS` | `MGET` reads all its keys at the same moment. |
| `SET key value [NX \| XX]` | Answered once it is saved to disk, like every write. There are no other options, and keys don't expire. |
| `MSET`, `DEL` | Change all of their keys or none. |
| `MULTI`, `EXEC`, `DISCARD`, `WATCH`, `UNWATCH` | Transactions, see below. |
| `VADD`, `VSIM`, `VREM` and others that start with `V` | See [Vectors](vectors.md#commands). |
| `AUTH`, `HELLO`, `PING`, `ECHO`, `SELECT 0`, `RESET`, `QUIT`, `INFO`, `CLIENT`, `COMMAND` | As far as clients need them to connect. |

Any other command or option is an error, never ignored. So there is no `INCR`, `EXPIRE` or `KEYS`, and there are no hashes, lists or sets. Store JSON instead, change it with [`KV.SET ... IFVERSION`](safe-updates.md), and list keys with `KV.SCAN`.

**Transactions** can have the commands for keys above and those for [vectors](vectors.md). `KV.GET`, `KV.SCAN` and searches only work in one that writes nothing. If any command in a transaction is refused, none of them runs. A watched key that didn't exist, and was made and deleted again, counts as unchanged.

## Tortoise's own commands

### Keys

| Command | Answer |
| --- | --- |
| `KV.GET key` | The value and its version, or null. |
| `KV.SET key value [NX \| XX \| IFVERSION version]` | The new version. Null if the key didn't exist, did, or has another version, and then nothing changes. |
| `KV.DEL key [IFVERSION version]` | 1, or 0 if there was no such key. Null if it has another version. |
| `KV.UPDATE [IFVERSION key version \| IFMISSING key \| IFEXISTS key ...] SET key value \| DEL key ...` | Makes all changes, or none if a condition doesn't hold. `UPDATED` and the new version of each changed key in order, or `REFUSED` and the keys that are in the way with their versions. |
| `KV.SCAN [PREFIX text] [START key] [END key] [WHERE field value] [LIMIT count]` | [A page](#pages) of keys with their values and versions, in key order. `WHERE` only lists some of them, see [Find keys](finding-keys.md#find-keys-by-what-is-in-their-values). |
| `KV.CHANGES [SINCE position] [PREFIX text] [LIMIT count] [WAIT milliseconds]` | A position, and the keys that [changed](finding-keys.md#hear-about-changes) since the one you pass. |

What this looks like in redis-py, with shortened versions:

```
KV.GET user:1                               ['Ada', '1a2b-3c4d']
KV.SET user:1 'Ada L.' IFVERSION 1a2b-3c4d  '1a2b-5e6f'
KV.SET user:1 'Ada K.' IFVERSION 1a2b-3c4d  None
KV.UPDATE IFMISSING user:1 SET user:1 Bob   ['REFUSED', [['user:1', '1a2b-5e6f']]]
KV.UPDATE IFMISSING user:2 SET user:2 Bob   ['UPDATED', ['1a2b-7a8b']]
KV.SCAN PREFIX user: LIMIT 1                ['user:2', [['user:1', 'Ada L.', '1a2b-5e6f']]]
```

### Branches

| Command | Answer |
| --- | --- |
| `BRANCH.USE name` | `OK`. Commands on this connection now work on that branch. |
| `BRANCH.CREATE name [FROM branch] [EXPIRESIN seconds]` | `OK`. Without `FROM`, the new branch is made from the one in use. |
| `BRANCH.EXPIRE name seconds \| NEVER` | `OK`. The branch is dropped that many seconds from now, or not any more. |
| `BRANCH.LIST` | Each branch, what it was made from, and when it expires, in seconds since 1970, or null. |
| `BRANCH.CHANGES name [START key] [LIMIT count]` | [A page](#pages) of keys that the branch changed, with their values before and after. |
| `BRANCH.MERGE name [IFCURRENT] [FIELDS] [ONCONFLICT FAIL \| BRANCH \| PARENT] [RESOLVE key version BRANCH \| PARENT ...]` | `MERGED` and how many keys changed in the parent, or `CONFLICTS` or `OUTDATED`. |
| `BRANCH.REFRESH name [FIELDS] [ONCONFLICT ...] [RESOLVE ...]` | `REFRESHED` and how many changes the branch still has of its own, or `CONFLICTS`. |
| `BRANCH.MERGE name ... PREVIEW [START key] [LIMIT count]` | Changes nothing. `PREVIEW` and [a page](#pages) of the keys that the same command without it would change, with their values now and after, or `CONFLICTS` or `OUTDATED`. Also for `BRANCH.REFRESH`. |
| `BRANCH.DROP name` | `OK`. |

The options of a merge, which [Branches](branches.md) explains:

| Option | Meaning |
| --- | --- |
| `FIELDS` | Combine JSON objects field by field. |
| `ONCONFLICT FAIL` | Change nothing if there is a conflict. This is the default. |
| `ONCONFLICT BRANCH`, `ONCONFLICT PARENT` | Use the value of that side for each conflict. |
| `RESOLVE key version BRANCH \| PARENT` | Pick a side for one key, if the parent's value still has that version. |
| `IFCURRENT` | Merge only if the parent hasn't changed since the branch was made or refreshed. |
| `PREVIEW` | Show what would change. |

`CONFLICTS` is followed by how many there are, and the first ones: key, value before, in the branch and in its parent, and the version in the parent.

**`CONFLICTS`, `OUTDATED` and `REFUSED` are answers and not errors,** so no client raises an exception for them. Check the first word.

### Vectors

These are the ones that Redis doesn't have. For the others, see [Vectors](vectors.md#commands).

| Command | Answer |
| --- | --- |
| `VEC.LIST [START name] [LIMIT count]` | [A page](#pages) of the names of the sets. |
| `VEC.CREATE set numbers [DISTANCE COSINE \| DOT \| EUCLIDEAN]` | Makes an empty set for vectors with that many numbers, and says how to [compare them](vectors.md#scores). 1, or 0 if there is such a set already. An error if there is one that is different. |
| `VEC.SEARCH set TEXT attribute words [ELE element \| FP32 bytes \| VALUES count number ...] [WITHSCORES] [WITHATTRIBS] [COUNT count] [FILTER expression]` | Elements found [by words](vectors.md#search-by-words-and-vectors-together), and by a vector too if there is one, best first. |
| `VEC.DROP set` | 1, or 0 if there was no such set. Deletes the set with all its vectors. |

### Indexes

| Command | Answer |
| --- | --- |
| `INDEX.CREATE field [PREFIX text]` | Makes a [stored index](finding-keys.md#stored-indexes) of that field, for keys that start with the text. 1 once it has all values, or 0 if there is such an index already. |
| `INDEX.LIST` | The field and prefix of each index of the branch, and whether it is `READY`, `BUILDING` or `DROPPING`. |
| `INDEX.DROP field [PREFIX text]` | 1 once the index is gone, or 0 if there was none. |

### Tokens and backups

| Command | Answer |
| --- | --- |
| `TOKEN.CREATE branch READ \| WRITE [EXPIRESIN seconds]` | The [token](access.md) and what it allows. |
| `TOKEN.LIST` | The tokens without their secrets. |
| `TOKEN.REVOKE id` | 1, or 0 if there is no such token. |
| `BACKUP.CREATE` | The new [backup](recovery.md#back-up-and-restore) once it is complete, with its size and how much of that is new. |
| `BACKUP.LIST` | The names of all backups, oldest first. |

## Pages

`KV.SCAN`, `BRANCH.CHANGES`, `VEC.LIST` and previews answer with one page. It has the key to pass as `START` for the next page, and then the list. That key is null only on the last page, so go on until it is, even if a page has fewer items than `LIMIT`. A page also ends once its keys and values reach 4 MiB.

```python
start = ""
while start is not None:
    start, page = store.execute_command("KV.SCAN", "PREFIX", "user:", "START", start)
    for key, value, version in page:
        print(key, value)
```

`LIMIT` is 100 by default and at most 1,000.

## Errors

Errors start with a word that programs can check:

| Error | Meaning | What to do |
| --- | --- | --- |
| `ERR` | The command can't work as it was sent. | Correct it. |
| `NOAUTH`, `WRONGPASS`, `NOPERM` | There is no valid token, the one sent isn't valid, or it doesn't allow that. Without tokens, `NOAUTH` follows a login that failed. | See [what each token allows](access.md). |
| `NOBRANCH` | There is no such branch. It may have been dropped, or [expired](branches.md#let-branches-expire). | |
| `BRANCHEXISTS` | There is a branch with that name already. | |
| `NOPARENT` | The branch it was made from is gone. | |
| `OLDPOSITION` | The server doesn't know everything that [changed](finding-keys.md#hear-about-changes) since then. | Get a new position, and read again. |
| `EXECABORT` | A command in the transaction was refused, so nothing was changed. | Correct that command. |
| `BUSY` | The server has [too much to do](operations.md#overload), or already makes a backup. Nothing was changed. | Try again later. |
| `READONLY` | This server is [a live copy](recovery.md#keep-a-live-copy-on-another-server). | Write to the first server. |
| `FAILED` | Something is wrong with the server or its disk. A change may still have been saved. | Read the keys to find out, and look at the server's log. |
| `NOPROTO` | `HELLO` asked for a version of the protocol other than 2 or 3. | |

## Limits

| What | Limit |
| --- | --- |
| A key | 16 KiB of UTF-8 text that doesn't start with a NUL character |
| A value | 4 MiB of any bytes |
| An update or a transaction | 1,000 keys, and 4 MiB in total |
| Conditions in a `KV.UPDATE` | 1,000 |
| Keys that one merge can `RESOLVE` | 1,000 |
| The name of a branch | 100 letters, digits, dots, dashes and underscores, not starting with a dot, and not `default` |
| Stored indexes | 16 per branch |
| The numbers of a vector | 32,768 |
| Results of a search | 1,000 |
| `KV.CHANGES` with `WAIT` | An hour |
| Connected clients | 10,000 |

For more changes at once, make them in a branch and merge it, which is also all or nothing.
