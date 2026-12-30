# Commands

- [Send a command](#send-a-command)
- [Keys](#keys), [branches](#branches), [vectors](#vectors), [indexes](#indexes), [tokens and backups](#tokens-and-backups)
- [Pages](#pages)
- [Several commands together](#several-commands-together)
- [Errors](#errors)
- [Limits](#limits)

## Send a command

A command works on one branch of one server, which an address can name:

| Address | For |
| --- | --- |
| `tortoise://127.0.0.1:8089` | The branch `main`, or the one that your [token](access.md) is limited to. |
| `tortoise://127.0.0.1:8089/try-1` | The branch `try-1`. |
| `tortoises://...` | The same, for a server with [TLS](operations.md#tls). |

Any other command or option than those on this page is an error, never ignored.

### From the command line

`tortoise` sends one command, and prints the value, or anything else as JSON:

```sh
tortoise SET user:1 Ada
tortoise -b try-1 GET user:1
tortoise -x SET report < report.pdf
```

`-b` picks the branch, `-u` the address, and `-x` takes the last argument from the standard input. The address can also be in `TORTOISE_URL`, a token in `TORTOISE_TOKEN`, and the certificate authority to trust in `TORTOISE_CA`. Install it with `cargo install --path . --bin tortoise`.

### From Python

[The client](../clients/python/tortoise_client.py) is one file without dependencies, for Python 3.9 or newer. Copy it next to your program.

```python
import tortoise_client

store = tortoise_client.connect("tortoise://127.0.0.1:8089", text=True)
store.call("SET", "user:1", "Ada")
store.call("BRANCH.CREATE", "try-1")
print(store.branch("try-1").call("KV.GET", "user:1"))
# {'value': 'Ada', 'version': '1a2be031368-3df5cf7e'}
```

- `connect` also takes a `token`, a `timeout` in seconds, and as `ca` a certificate authority to trust. Without `text=True`, values are bytes.
- `call` raises a `TortoiseError` if the command is [refused](#errors), with its `code`.
- `call_many` sends many commands without waiting for each answer, which is much faster. They can take effect in any order.
- `transact` sends commands that [take effect together](#several-commands-together).

### From other languages

Use [a client for Redis](redis.md), or write one for [the protocol](protocol.md).

## Keys

| Command | Answer |
| --- | --- |
| `GET key` | The value, or null. |
| `MGET key ...` | A list of the values, all from the same moment. |
| `EXISTS key ...` | How many of the keys there are. |
| `SET key value [NX \| XX]` | `OK`, or null if nothing was changed: with `NX` because the key exists, or with `XX` because it doesn't. |
| `MSET key value ...` | `OK`. Sets all keys or none. |
| `DEL key ...` | How many keys were deleted. Deletes all or none. |
| `KV.GET key` | The `value` and its `version`, or null. |
| `KV.SET key value [NX \| XX \| IFVERSION version]` | The new version. Null if the key exists, doesn't, or has another version, and then nothing changes. |
| `KV.DEL key [IFVERSION version]` | 1, or 0 if there was no such key. Null if it has another version. |
| `KV.UPDATE [IFVERSION key version \| IFMISSING key \| IFEXISTS key ...] SET key value \| DEL key ...` | Makes all changes, or none if a condition doesn't hold. The `status` is `UPDATED`, with the new `versions` of the changed keys in order. Or it is `REFUSED`, with the `keys` that are in the way, each with its `key` and `version`. |
| `KV.SCAN [PREFIX text] [START key] [END key] [WHERE field value] [LIMIT count]` | [A page](#pages) of `items` in key order, each with its `key`, `value` and `version`. `WHERE` only lists some of them, see [Find keys](finding-keys.md#find-keys-by-what-is-in-their-values). |
| `KV.CHANGES [SINCE position] [PREFIX text] [LIMIT count] [WAIT milliseconds]` | A `position`, and the `keys` that [changed](finding-keys.md#hear-about-changes) since the one you pass. |

Every write is answered once it is saved to disk. Keys don't expire.

For example, with shortened versions:

```
KV.GET user:1                               {"value":"Ada","version":"1a2b-3c4d"}
KV.SET user:1 'Ada L.' IFVERSION 1a2b-3c4d  1a2b-5e6f
KV.SET user:1 'Ada K.' IFVERSION 1a2b-3c4d  null
KV.UPDATE IFMISSING user:1 SET user:1 Bob   {"status":"REFUSED","keys":[{"key":"user:1","version":"1a2b-5e6f"}]}
KV.UPDATE IFMISSING user:2 SET user:2 Bob   {"status":"UPDATED","versions":["1a2b-7a8b"]}
KV.SCAN PREFIX user: LIMIT 1                {"next":"user:2","items":[{"key":"user:1","value":"Ada L.","version":"1a2b-5e6f"}]}
```

## Branches

| Command | Answer |
| --- | --- |
| `BRANCH.CREATE name [FROM branch] [EXPIRESIN seconds]` | `OK`. Without `FROM`, the new branch is made from the one that the command works on. |
| `BRANCH.EXPIRE name seconds \| NEVER` | `OK`. The branch is dropped that many seconds from now, or not any more. |
| `BRANCH.LIST` | The `name` of each branch, its `parent`, which it was made from, and when it expires as `expires_at`, in seconds since 1970, or null. |
| `BRANCH.CHANGES name [START key] [LIMIT count]` | [A page](#pages) of the `changes` in the branch, each with the `key` and its values `before` and `after`. |
| `BRANCH.MERGE name [IFCURRENT] [FIELDS] [ONCONFLICT FAIL \| BRANCH \| PARENT] [RESOLVE key version BRANCH \| PARENT ...]` | The `status` is `MERGED`, with the `count` of keys that changed in the parent, or it is `CONFLICTS` or `OUTDATED`. |
| `BRANCH.REFRESH name [FIELDS] [ONCONFLICT ...] [RESOLVE ...]` | The `status` is `REFRESHED`, with the `count` of changes that the branch still has of its own, or it is `CONFLICTS`. |
| `BRANCH.MERGE name ... PREVIEW [START key] [LIMIT count]` | Changes nothing. The `status` is `PREVIEW`, with [a page](#pages) of the `changes` that the same command without it would make, with the values now as `before` and then as `after`. Or it is `CONFLICTS` or `OUTDATED`. Also for `BRANCH.REFRESH`. |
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

With `CONFLICTS`, `count` is how many there are, and `conflicts` has the first ones. Each has the `key`, its values `before`, in the `branch` and in its `parent`, and the `version` in the parent.

**`CONFLICTS`, `OUTDATED` and `REFUSED` are answers and not errors,** so no client raises an exception for them. Check the `status`.

## Vectors

These work on whole sets, or search by words. For all others, see [Vectors](vectors.md#commands).

| Command | Answer |
| --- | --- |
| `VEC.LIST [START name] [LIMIT count]` | [A page](#pages) of the `names` of the sets. |
| `VEC.CREATE set numbers [DISTANCE COSINE \| DOT \| EUCLIDEAN]` | Makes an empty set for vectors with that many numbers, and says how to [compare them](vectors.md#scores). True, or false if there is such a set already. An error if there is one that is different. |
| `VEC.SEARCH set TEXT attribute words [ELE element \| FP32 bytes \| VALUES count number ...] [WITHSCORES] [WITHATTRIBS] [COUNT count] [FILTER expression]` | Elements found [by words](vectors.md#search-by-words-and-vectors-together), and by a vector too if there is one, best first. |
| `VEC.DROP set` | True, or false if there was no such set. Deletes the set with all its vectors. |

## Indexes

| Command | Answer |
| --- | --- |
| `INDEX.CREATE field [PREFIX text]` | Makes a [stored index](finding-keys.md#stored-indexes) of that field, for keys that start with the text. True once it has all values, or false if there is such an index already. |
| `INDEX.LIST` | The `field` and `prefix` of each index of the branch, and its `state`: `READY`, `BUILDING` or `DROPPING`. |
| `INDEX.DROP field [PREFIX text]` | True once the index is gone, or false if there was none. |

## Tokens and backups

| Command | Answer |
| --- | --- |
| `TOKEN.CREATE branch READ \| WRITE [EXPIRESIN seconds]` | The [`token`](access.md), its `id`, and what it allows. |
| `TOKEN.LIST` | The tokens without their secrets. |
| `TOKEN.REVOKE id` | True, or false if there is no such token. |
| `BACKUP.CREATE` | The new [backup](recovery.md#back-up-and-restore) once it is complete, with its size and how much of that is new. |
| `BACKUP.LIST` | The names of all backups, oldest first. |

## Pages

`KV.SCAN`, `BRANCH.CHANGES`, `VEC.LIST` and previews answer with one page. Its `next` is the key to pass as `START` for the next page. It is null only on the last page, so go on until it is, even if a page has fewer items than `LIMIT`. A page also ends once its keys and values reach 4 MiB.

```python
start = ""
while start is not None:
    page = store.call("KV.SCAN", "PREFIX", "user:", "START", start)
    for item in page["items"]:
        print(item["key"], item["value"])
    start = page["next"]
```

`LIMIT` is 100 by default and at most 1,000.

## Several commands together

Commands that are sent in one request take effect together, or not at all, and see the same moment:

```python
moved = store.transact(["SET", "ticket:1:owner", "Ada"], ["DEL", "queue:1"], ["GET", "user:1"])
print(moved)
# ['OK', 0, 'Ada']
```

That works with `GET`, `MGET`, `EXISTS`, `SET`, `MSET`, `DEL`, and the commands for [vectors](vectors.md#commands), except `VEC.LIST` and `VEC.DROP`. `KV.GET`, `KV.SCAN`, `VSIM`, `VEC.SEARCH`, `VRANGE`, `VCARD` and `VINFO` only work if no command in the request writes. If one of them is refused, nothing is changed. To change keys only if they are still as you have read them, use [`KV.UPDATE`](safe-updates.md#change-several-keys-at-once).

## Errors

An error has a code that programs can check. If the server is sure that the command had no effect, it says that too, as `unchanged` in Python. Only `FAILED`, and an `INDEX.CREATE`, `INDEX.DROP` or `VEC.DROP` that stopped halfway, can have changed something.

| Error | Meaning | What to do |
| --- | --- | --- |
| `ERR` | The command can't work as it was sent. | Correct it. |
| `NOAUTH`, `WRONGPASS`, `NOPERM` | There is no valid token, the one sent isn't valid, or it doesn't allow that. | See [what each token allows](access.md). |
| `NOBRANCH` | There is no such branch. It may have been dropped, or [expired](branches.md#let-branches-expire). | |
| `BRANCHEXISTS` | There is a branch with that name already. | |
| `NOPARENT` | The branch it was made from is gone. | |
| `OLDPOSITION` | The server doesn't know everything that [changed](finding-keys.md#hear-about-changes) since then. | Get a new position, and read again. |
| `BUSY` | The server has [too much to do](operations.md#overload), or already makes a backup. Nothing was changed. | Try again later. |
| `READONLY` | This server is [a live copy](recovery.md#keep-a-live-copy-on-another-server). | Write to the first server. |
| `FAILED` | Something is wrong with the server or its disk. A change may still have been saved. | Read the keys to find out, and look at the server's log. |
| `STOPPING` | The server is being stopped, and ends the connection. What has no answer wasn't done. | Connect again later. |
| `NOPROTO` | The client and the server have versions that don't fit together. | Use the client of the server's version. |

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
| Commands in one request | 1,000 |
| Connected clients | 10,000 |

For more changes at once, make them in a branch and merge it, which is also all or nothing.
