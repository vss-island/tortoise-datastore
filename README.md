# Tortoise data store

A key-value store and vector database with cheap branches, for the clients of Redis, built on a log-structured merge tree. An AI agent, or anyone else, can try changes in a branch, compare them, and then merge or drop the branch. Each branch has its own view of the [vectors](#vectors) too, and can be searched by itself.

## Run it

You need [Rust](https://rustup.rs) 1.89 or newer and the OpenSSL development files:

- Debian or Ubuntu: `sudo apt install build-essential pkg-config libssl-dev`
- macOS: `brew install openssl@3 pkg-config`

Then, from a clone of this repository:

```sh
cargo run --bin server
```

The server listens on `127.0.0.1:8089` for clients, and on `http://127.0.0.1:8088` for [monitoring](#health-and-metrics). It creates a `data` folder for its files. Stop it with Ctrl+C. To run it as a service, see [Run it in production](#run-it-in-production).

## Try it

Tortoise speaks the protocol of Redis (RESP, versions 2 and 3), so clients for Redis work in any language. With `redis-cli`, store a value, read it back, list keys, and delete it:

```sh
redis-cli -p 8089 SET user:1 Ada
redis-cli -p 8089 GET user:1
redis-cli -p 8089 KV.SCAN PREFIX user:
redis-cli -p 8089 DEL user:1
```

Or in Python, with a [branch](#branches):

```python
import redis

store = redis.from_url("redis://127.0.0.1:8089", decode_responses=True)
store.execute_command("BRANCH.CREATE", "try-1")

agent = redis.from_url("redis://try-1@127.0.0.1:8089", decode_responses=True)
agent.set("user:1", "Ada Lovelace")
store.execute_command("BRANCH.MERGE", "try-1")
```

The user in the address is the branch that commands work on. Without one it is `main`, or the branch that the token is limited to. With [tokens](#limit-access) on, the token is the password: `redis://try-1:{token}@127.0.0.1:8089`. With [TLS](#tls) on, addresses start with `rediss://`.

A connection can send many commands without waiting for each answer, which is much faster than one at a time.

## Commands

### Commands that Redis has too

| Command | Notes |
| --- | --- |
| `GET`, `MGET`, `EXISTS` | `MGET` reads all its keys at the same moment. |
| `SET key value [NX \| XX]` | Answered once it is saved to disk, like every write. There are no other options, and keys don't expire. |
| `MSET`, `DEL` | Change all of their keys or none. |
| `MULTI`, `EXEC`, `DISCARD`, `WATCH`, `UNWATCH` | Transactions, with the commands above and those for [vectors](#vectors), and with `KV.GET`, `KV.SCAN` and searches if nothing is written. If any command in one is refused, none of them runs. A watched key that didn't exist, and was made and deleted again, counts as unchanged. |
| `VADD`, `VSIM`, `VREM` and others that start with `V` | See [Vectors](#vectors). |
| `AUTH`, `HELLO`, `PING`, `ECHO`, `SELECT 0`, `RESET`, `QUIT`, `INFO`, `CLIENT`, `COMMAND` | As far as clients need them to connect. |

Any other command or option is an error, never ignored. Keys must be UTF-8 text that doesn't start with a NUL character, and values can hold any bytes. A key can have up to 16 KiB, and a value up to 4 MiB. An update or a transaction can have up to 1,000 keys, and also 4 MiB in total.

### Tortoise's own commands

| Command | Answer |
| --- | --- |
| `KV.GET key` | The value and its version, or null. |
| `KV.SET key value [NX \| XX \| IFVERSION version]` | The new version. Null if the key didn't exist, did, or has another version, and then nothing changes. |
| `KV.DEL key [IFVERSION version]` | 1, or 0 if there was no such key. Null if it has another version. |
| `KV.UPDATE [IFVERSION key version \| IFMISSING key \| IFEXISTS key ...] SET key value \| DEL key ...` | Makes all changes, or none if a condition doesn't hold. `UPDATED` and the new version of each changed key in order, or `REFUSED` and the keys that are in the way with their versions. |
| `KV.SCAN [PREFIX text] [START key] [END key] [WHERE field value] [LIMIT count]` | The key to pass as `START` for the next page, which is null on the last one, and a list of keys with their values and versions, in key order. `WHERE` only lists some of them, see [below](#find-keys-by-what-is-in-their-values). |
| `KV.CHANGES [SINCE position] [PREFIX text] [LIMIT count] [WAIT milliseconds]` | A position, and the keys that [changed](#hear-about-changes) since the one you pass. |
| `INDEX.CREATE field [PREFIX text]` | Makes a [stored index](#find-keys-by-what-is-in-their-values) of that field, for keys that start with the text. 1 once it has all values, or 0 if there is such an index already. |
| `INDEX.LIST` | The field and prefix of each index of the branch, and whether it is `READY`, `BUILDING` or `DROPPING`. |
| `INDEX.DROP field [PREFIX text]` | 1 once the index is gone, or 0 if there was none. |
| `VEC.LIST [START name] [LIMIT count]` | A page of the sets of [vectors](#vectors): the name to pass as `START` for the next page, or null, and a list of names. |
| `VEC.CREATE set numbers [DISTANCE COSINE \| DOT \| EUCLIDEAN]` | Makes an empty set for vectors with that many numbers, and says how to [compare them](#vectors). 1, or 0 if there is such a set already. An error if there is one that is different. |
| `VEC.SEARCH set TEXT attribute words [ELE element \| FP32 bytes \| VALUES count number ...] [WITHSCORES] [WITHATTRIBS] [COUNT count] [FILTER expression]` | Elements found [by words](#search-by-words-and-vectors-together), and by a vector too if there is one, best first. |
| `VEC.DROP set` | 1, or 0 if there was no such set. Deletes the set with all its vectors. |
| `BRANCH.USE name` | `OK`. Commands on this connection now work on that branch. |
| `BRANCH.CREATE name [FROM branch] [EXPIRESIN seconds]` | `OK`. Without `FROM`, the new branch is made from the one in use. |
| `BRANCH.EXPIRE name seconds \| NEVER` | `OK`. The branch is dropped that many seconds from now, or not any more. |
| `BRANCH.LIST` | Each branch, what it was made from, and when it expires, in seconds since 1970, or null. |
| `BRANCH.CHANGES name [START key] [LIMIT count]` | Like `KV.SCAN`, a page of keys that the branch changed, with their values before and after. |
| `BRANCH.MERGE name [IFCURRENT] [FIELDS] [ONCONFLICT FAIL \| BRANCH \| PARENT] [RESOLVE key version BRANCH \| PARENT ...]` | `MERGED` and how many keys changed, or `CONFLICTS`, how many there are, and the first ones: key, value before, in the branch and in its parent, and the version in the parent. With `IFCURRENT`, `OUTDATED` if the parent has news. See [below](#when-both-sides-changed). |
| `BRANCH.REFRESH name [FIELDS] [ONCONFLICT ...] [RESOLVE ...]` | `REFRESHED` and how many changes the branch still has of its own, or conflicts as above. |
| `BRANCH.MERGE name ... PREVIEW [START key] [LIMIT count]` | Changes nothing. `PREVIEW` and a page of the keys that the same command without it would change, with their values now and after, or `CONFLICTS` or `OUTDATED` as above. Also for `BRANCH.REFRESH`. See [below](#look-before-you-merge). |
| `BRANCH.DROP name` | `OK`. |
| `TOKEN.CREATE branch READ \| WRITE [EXPIRESIN seconds]` | The token and what it allows. |
| `TOKEN.LIST`, `TOKEN.REVOKE id` | The tokens without their secrets, and 1, or 0 if there is no such token. |
| `BACKUP.CREATE`, `BACKUP.LIST` | The new backup once it is complete, with its size and how much of that is new, and the names of all. |

A page ends once its keys and values reach 4 MiB, so it can hold fewer items than `LIMIT`, which is 100 by default and at most 1,000, even if more follow. The key for the next page is null only on the last one.

A merge with conflicts, an outdated one and a refused update are answers and not errors, so check the first word.

### Find keys by what is in their values

`KV.SCAN` with `WHERE` only lists keys whose value is a JSON object with a certain text in a field, or in the list that the field holds:

```sh
redis-cli -p 8089 SET note:1 '{"title":"Soup","tags":["food","winter"]}'
redis-cli -p 8089 KV.SCAN PREFIX note: WHERE tags food
```

It combines with the other options, and works the same in branches. Nothing has to be set up: Tortoise makes an index the first time that it needs one, and keeps it in memory, up to 64 MB for all of them. Writes don't get slower. The first scan for a field reads all values in its range, about half a second for a million small ones, and so does the first one after a restart. Later scans only read the blocks with matches and what is new, which took about 2 milliseconds for the same values. If the indexes don't all fit in memory, those that weren't used for a while are made again when needed.

If the first scan is too slow, or the indexes don't fit in memory, store the index:

```sh
redis-cli -p 8089 INDEX.CREATE tags PREFIX note:
```

Every write then also saves what it changes in the index, and `KV.SCAN` uses it for ranges within that prefix, right after a restart too. In return, writes take longer and the index needs space. With three tags for each value of about 130 bytes, we measured 43,000 new keys per second instead of 113,000, and 1.3 to 2.6 times the disk space. An index belongs to the branch in use, and branches made from it later start with it. Merges keep it up to date, but don't bring over an index that only the other branch has. A single write that would add very many entries makes shorter ones for some keys, which lookups for any text of the field then have to check too. A branch can have 16 indexes. If making or dropping one is interrupted, `INDEX.LIST` shows it as `BUILDING` or `DROPPING`, and the same command finishes it. Versions of Tortoise from before stored indexes refuse to open a store that has one.

The text must be the same, with the same case. Whole numbers, `true` and `false` match as they are written in JSON, such as `WHERE size 12`. Other numbers, `null` and what is inside of nested objects or lists never match. A scan can have one `WHERE`.

### Hear about changes

An agent that works with others can wait for them, and doesn't have to read the same keys again and again. `KV.CHANGES` returns a position. With `SINCE` and that position, it returns the keys of the branch in use that were set or deleted after it, and a new position to go on from. With `WAIT`, it answers as soon as there is such a key, and with an empty list if none comes in that time, which can be up to an hour:

```python
import redis

store = redis.from_url("redis://127.0.0.1:8089", decode_responses=True)

def follow(prefix):
    """Yields what each key with this prefix is now, and again whenever that changes."""
    position = None
    while True:
        if position is None:
            position, _ = store.execute_command("KV.CHANGES")
            start = ""
            while start is not None:
                start, page = store.execute_command("KV.SCAN", "PREFIX", prefix, "START", start)
                yield from ((key, value) for key, value, _ in page)
        try:
            position, keys = store.execute_command(
                "KV.CHANGES", "SINCE", position, "PREFIX", prefix, "WAIT", 60_000)
        except redis.ResponseError as error:
            if not str(error).startswith("OLDPOSITION"):
                raise
            position = None
            continue
        if keys:
            yield from zip(keys, store.mget(keys))
```

First get a position and then read, as above, and you miss nothing, also if the connection breaks in between. A key that changed several times is listed once, and you can hear about a change that you have already seen. `LIMIT` works as in `KV.SCAN`, and the position is then that of the last key in the answer. Merging a branch counts as changing the keys in its parent. A vector is listed as its set and its element, but not if there is a `PREFIX`.

The server keeps the latest changes in memory, up to 16 MB for all branches together, and from the first `KV.CHANGES` on. If it can't tell what changed, the answer is the error `OLDPOSITION`: after a restart or on another server, if there were too many changes since, or if the branch was made or refreshed since. Then get a new position and read again. A waiting client needs a connection, but doesn't count towards [the limit for requests](#overload).

### Errors

Errors start with a word that programs can check:

| Error | Meaning |
| --- | --- |
| `ERR` | The command can't work as it was sent. |
| `NOAUTH`, `WRONGPASS`, `NOPERM` | There is no valid token, the one sent isn't valid, or it doesn't allow that. |
| `OLDPOSITION` | The server doesn't know everything that [changed](#hear-about-changes) since then. |
| `NOBRANCH`, `BRANCHEXISTS`, `NOPARENT` | There is no such branch, there already is one, or the branch it was made from is gone. |
| `EXECABORT` | A command in the transaction was refused, so nothing was changed. |
| `BUSY` | The server has too much to do. Nothing was changed, so try again later. |
| `FAILED` | Something is wrong with the server or its disk. A change may still have been saved. |

## Vectors

A vector is a list of numbers, such as the embedding of a text, that is close to the vectors of similar things. Tortoise keeps vectors in sets, and finds those that are most similar to another one. The commands are those of [Redis' vector sets](https://redis.io/docs/latest/develop/data-types/vector-sets/), so clients that have methods for them can use those:

```python
import redis

store = redis.from_url("redis://127.0.0.1:8089", decode_responses=True)
facts = store.vset()
facts.vadd("facts", [0.1, 0.9, 0.2], "fact-1", attributes={"status": "active", "tags": ["food"]})
facts.vadd("facts", [0.8, 0.1, 0.3], "fact-2", attributes={"status": "old", "tags": []})
facts.vsim("facts", [0.2, 0.8, 0.1], with_scores=True, count=5,
           filter='.status == "active" and "food" in .tags')
```

| Command | Answer |
| --- | --- |
| `VADD set FP32 bytes \| VALUES count number ... element [SETATTR json]` | 1 if the element is new, or 0 if its vector was replaced. Makes a set that compares by cosine if there is none, and all vectors in it must then have as many numbers as the first. Without `SETATTR`, the element keeps the attributes that it has. |
| `VSIM set ELE element \| FP32 bytes \| VALUES count number ... [WITHSCORES] [WITHATTRIBS] [COUNT count] [EPSILON distance] [FILTER expression]` | The most similar elements, best first, and those with the same score by name. 10 unless `COUNT` says otherwise, and at most 1,000. |
| `VREM set element` | 1, or 0 if there was no such element. |
| `VSETATTR set element json`, `VGETATTR set element` | Changes or reads the attributes, a JSON object. An empty text removes them. |
| `VEMB set element` | The numbers, just as they were stored. |
| `VCARD set`, `VDIM set`, `VINFO set` | How many vectors there are, how many numbers each has, or both. `VCARD` and `VINFO` go through the whole set. |
| `VISMEMBER set element` | 1 or 0. |
| `VRANGE set start end [count]` | Elements by name, from `-` or `[first` or `(before` to `+` or `[last` or `(behind`. Up to 1,000 at once. |

- **Scores** depend on how the set compares vectors. Use what the maker of your embedding model recommends. `VADD` makes sets that use the cosine, and `VEC.CREATE` those that use something else. That can't be changed later.

  | Distance | Score | `EPSILON 0.2` |
  | --- | --- | --- |
  | `COSINE` | From 1 for the same direction, over 0.5 for unrelated vectors, to 0 for opposite ones: (1 + cosine similarity) / 2. The length of a vector doesn't matter. | Leaves out scores below 0.8. |
  | `DOT` | The dot product. Higher is more similar. | An error. |
  | `EUCLIDEAN` | The distance between the two. **Lower** is more similar, and 0 is the same. | Leaves out scores above 0.2. |

- **Filters** are the [expressions of Redis](https://redis.io/docs/latest/develop/data-types/vector-sets/filtered-search/): `==`, `!=`, `<`, `<=`, `>`, `>=`, `in`, `and`, `or`, `not`, arithmetic and parentheses. A vector without one of the fields is never found, even with `or`, and `not` applies only to what is right behind it, so write `not (.year == 1999)`.
- **Branches:** a set can be changed and searched in each branch. The branches share the vectors that they have in common, on disk and in memory. A merge works for each vector, like for any other key.
- **Transactions:** `MULTI` can store a vector together with other keys. To add one only if nothing similar is there, let everyone who adds one also write to the same ordinary key. `WATCH` that key, search, and then add the vector and write to the key in `MULTI`.

### Search by words and vectors together

Vectors find what has a similar meaning, but are bad at names, numbers and error codes. Words find exactly those, but miss what is said differently. `VEC.SEARCH` does both. Put the text into an attribute, and pass the question twice, as words and as a vector:

```sh
redis-cli -p 8089 VADD facts VALUES 3 0.1 0.9 0.2 fact-1 SETATTR '{"text":"The deploy fails with E1042 if the disk is full"}'
redis-cli -p 8089 VEC.SEARCH facts TEXT text "what does E1042 mean" VALUES 3 0.2 0.8 0.1 COUNT 5
```

- **Together:** each search ranks the elements by itself, and an element gets 1 / (60 + rank) points from each of the two. So those that both find come first. This is called reciprocal rank fusion. The score is the sum. From each search, the best 100 count, or four times `COUNT` if that is more.
- **Only words:** leave out the vector. The score then comes from the formula BM25: rare words count more than frequent ones, and a word counts more in a short text. An element needs only one of the words. Its score is above 0, and higher is better.
- **Words** are letters and digits without anything between them, in upper or lower case. Each Chinese or Japanese character is a word. Other forms of a word are different words, so `deploy` doesn't find `deployed`. The vector makes up for that. You can search for up to 256 different words.
- **The attribute** must hold a text or a list of texts. Elements without one are only found by their vector.
- **Filters** and branches work as in `VSIM`. With a filter, only the elements that it lets through count when it comes to how rare a word is.

Nothing has to be set up, and writes don't get slower. The first search in an attribute counts the words of all texts, and keeps that in memory for the next ones, together with the vectors. The words can have up to a quarter of `TORTOISE_VECTOR_MEMORY_MB`. On a machine with 4 cores and with 100,000 texts of about 40 words, later searches took 6 ms by words, and 11 ms by words and vectors together, compared to 3 ms by vectors alone. The words took up 23 MB. Without room for them, a search by words took 27 ms.

### Differences from Redis

- Redis only compares by cosine, so it has no `VEC.CREATE`. It has no `VEC.SEARCH` either, but `FT.HYBRID`, which works on an index of keys.
- Every search looks at all vectors of the set, so it finds the best ones ([almost certainly](#speed-and-memory)). Redis only finds most of them, but is faster in large sets. The options `EF`, `M`, `CAS`, `FILTER-EF`, `TRUTH` and `NOTHREAD` only matter for the way Redis searches, so they change nothing here.
- Vectors are stored as they are, and Redis rounds them by default. Scores can therefore differ slightly. `NOQUANT` is accepted, and `Q8`, `BIN`, `REDUCE` and `VEMB` with `RAW` are errors.
- Sets have names of their own, apart from the keys. `GET`, `SET`, `EXISTS`, `DEL` and `WATCH` don't work on them, so delete a set with `VEC.DROP`. A set stays when its last vector is removed.
- `VEC.DROP` makes the set disappear at once and then deletes its vectors in steps. If a merge brings back the set before the last step, or after a crash in between, the vectors that weren't deleted yet are in it again.
- Names of elements must be UTF-8 text, attributes a JSON object, and numbers finite.
- `VLINKS` and `VRANDMEMBER` don't exist.

### Speed and memory

A search takes time in proportion to the size of the set. In sets of more than a few thousand vectors, it uses all processor cores that no other search uses. With 768 numbers per vector, a single search took about 1 ms for 20,000 vectors and 3.5 ms for 150,000 on a machine with 4 cores. Other commands can take a millisecond or two longer meanwhile. It takes longer if thousands of vectors are the same or nearly so. Filters add little, unless they rule out nearly everything. As many searches run at once as there are cores, and others wait. If too many wait, a search gets a `BUSY` error. Searches stop if their client closes the connection, or its sending side.

Vectors that were searched stay in memory, up to `TORTOISE_VECTOR_MEMORY_MB`. Vectors with more than 128 numbers are kept as codes with 4 bits per number, so 340,000 of the vectors above take about 200 MB with their names and attributes. A search compares the codes, and then reads the few vectors that can be among the best from disk to compare them exactly. So the scores are exact, and the chance that a search misses a vector is below one in a million. Vectors for which there is no memory are read from disk for each search. The server loads nothing at its start, so the first search in a set takes longer. With all 4 cores, it took about 0.1 s for 50,000 vectors and 0.6 s for 340,000, or 3 s if the operating system had to read the files from disk.

## Safe updates

When several agents work on the same keys, one can overwrite what another just wrote. These commands prevent that. They work the same way on every branch.

### Change a key only if nobody else did

Every write gives a key a new version. `KV.GET` returns it with the value, and `KV.SET` returns the new one. Send back the version that you read:

```sh
redis-cli -p 8089 KV.GET user:1
redis-cli -p 8089 KV.SET user:1 'Ada Lovelace' IFVERSION 1a2be031368-3df5cf7e
```

If the key was written or deleted in the meantime, nothing changes and the answer is null. Read the key again and decide what to do.

### Change several keys at once

`KV.UPDATE` makes all of its changes or none, even if the server crashes. No other command sees only some of them.

```sh
redis-cli -p 8089 KV.UPDATE IFVERSION stock 1a2be031368-1ad5be0d IFMISSING order:7 \
  SET stock 2 SET order:7 '1 book' DEL cart:7
```

The conditions come first, and can be about keys that you only read. If one doesn't hold, nothing changes, and the answer has the current versions of the keys that are in the way. Each key can be in one condition and one change.

An update can have up to 1,000 changes and 1,000 conditions. For more than that, make the changes in a branch and merge it, which is also all or nothing.

`MULTI` and `WATCH` prevent the same problems, and many clients have helpers for them. `KV.UPDATE` needs only one step, and doesn't depend on the connection.

If you get no answer or a `FAILED` error, the change may still have been saved, and sending it again can then be refused. Read the keys to find out.

## Branches

A branch starts out equal to the branch it is made from, and later changes on either side don't show up on the other. Making one takes the same short time however much data there is, because it copies nothing.

```sh
redis-cli -p 8089 BRANCH.CREATE try-1
redis-cli -u redis://try-1@127.0.0.1:8089 SET user:1 'Ada Lovelace'
redis-cli -p 8089 BRANCH.CHANGES try-1
redis-cli -p 8089 BRANCH.MERGE try-1
redis-cli -p 8089 BRANCH.DROP try-1
```

- `BRANCH.MERGE` makes the branch's changes in the branch it was made from, all at once.
- `BRANCH.REFRESH` takes in what has changed since in the branch it was made from. The branch keeps its own changes.
- `BRANCH.DROP` deletes the branch and its unmerged changes.

To keep an agent away from `main`, give it `redis://try-1@127.0.0.1:8089` as the address of its store. On its own this prevents mistakes, not attacks, because the agent can switch to another branch. To enforce it, also give the agent [a token for that branch](#limit-access).

Agents can crash or forget to clean up, and each branch that they leave behind keeps [old data on disk](#disk-space). So give a branch a time to live, such as a day:

```sh
redis-cli -p 8089 BRANCH.CREATE try-2 EXPIRESIN 86400
redis-cli -p 8089 BRANCH.EXPIRE try-2 86400
```

The second command gives it another day from now. Using or merging the branch doesn't. Once the time is over, the server drops the branch within a few seconds, with its unmerged changes and [its tokens](#limit-access), just like `BRANCH.DROP`. That goes by the clock of the server, and if the server was stopped at that time, by when it starts again. This is also true for a [backup](#back-up-and-restore) that you start later.

### Look before you merge

`BRANCH.CHANGES` shows what the branch did. To see what a merge would do to the parent, which others may have changed too, add `PREVIEW` to the command with all its other options:

```sh
redis-cli -p 8089 BRANCH.MERGE try-1 FIELDS PREVIEW
```

The answer has `PREVIEW`, the key that the next page starts with, or null, and for each key that would change, the value in the parent now and the one after the merge. If the merge would be refused, the answer is the same as that of the merge. To see the rest despite conflicts, add `ONCONFLICT PARENT`. With `BRANCH.REFRESH`, the values are those of the branch.

Previews and `BRANCH.CHANGES` take time in proportion to what the branch changed, about a second for 300,000 keys. As many run at once as there are cores, and others wait. If too many wait, they get a `BUSY` error. They stop if their client closes the connection.

Both sides can change after the preview, and pages are not all from the same moment. To merge just what you saw, let nobody write to the branch, and use `IFCURRENT` for all pages of the preview and for the merge.

### When both sides changed

If both sides set a key to different values, a merge or a refresh changes nothing. It answers `CONFLICTS`, how many there are, and up to 1,000 of them or 4 MiB, each with the key, its value before, in the branch, and in its parent, and the version in the parent.

**Combine fields.** With `FIELDS`, values that are JSON objects are combined, also objects inside of them. If one agent set the priority of a ticket and another its assignee, the result has both. Only a field that both sides set to different values is still a conflict, and so is a list that both changed. Leave the option out if the fields of a value depend on each other.

```sh
redis-cli -p 8089 BRANCH.MERGE try-1 FIELDS
```

**Pick a side.** `ONCONFLICT BRANCH` or `ONCONFLICT PARENT` picks one for all conflicts. With `FIELDS`, it picks only the fields in conflict, but still the whole value if the two can't be combined: if one of them or the value before isn't a JSON object, has the same field twice, or if the result would be longer than 4 MiB. A refresh is a good time to do that for a branch that is in use for long, because it changes nothing in the parent, and you can check the result before you merge.

**Resolve keys one by one.** `RESOLVE key version BRANCH` uses the value of the branch for that key, and `RESOLVE key version PARENT` that of the parent, always the whole value. To combine them yourself, first store the result in the branch. The version is the last item of the conflict, or `MISSING` if it is null. If the parent's value was changed since, the key is a conflict again, whatever the other options say, so you never overwrite what you haven't seen:

```sh
redis-cli -u redis://try-1@127.0.0.1:8089 SET user:1 'Ada King, Countess of Lovelace'
redis-cli -p 8089 BRANCH.MERGE try-1 RESOLVE user:1 1a2be031368-3df5cf7e BRANCH
```

With `PARENT`, this also leaves out a change of the branch that is no conflict. A merge can resolve up to 1,000 keys. For vectors, use `ONCONFLICT`. `FIELDS` makes no difference for them.

**Merge only what you checked.** Some mistakes are in no single key. If two branches each lower a count from 5 to 4, both wrote the same value, so that is not a conflict, and the merged count is wrong. For such data, refresh the branch, work out values that depend on several keys again, and merge with `IFCURRENT`. If anything in the parent changed since the refresh, nothing is merged and the answer is `OUTDATED`. Then start over with the refresh:

```python
while True:
    store.execute_command("BRANCH.REFRESH", "try-1", "FIELDS", "ONCONFLICT", "PARENT")
    count_again(agent)
    if store.execute_command("BRANCH.MERGE", "try-1", "IFCURRENT")[0] == "MERGED":
        break
```

**Replace, don't mix.** A merge only brings over what the branch changed. If several branches each hold another complete solution to the same problem, merging a second one keeps what the first one changed in all other keys, also with `ONCONFLICT BRANCH`, and the mix of both can be wrong. So compare the branches and merge only the best one, with `IFCURRENT`. If another one is in the parent already, refresh your branch, store the whole solution in it again, and then merge with `IFCURRENT`.

### After a merge

The branch stays, and the next merge only looks at later changes. It doesn't pick up what others changed in the parent, so refresh it for that.

Names have up to 100 letters, digits, dots, dashes and underscores, and can't start with a dot.

## Limit access

Out of the box the server has no access control, and only your own machine can reach it. Set an admin token to require a token from every client:

```sh
export TORTOISE_ADMIN_TOKEN=$(openssl rand -hex 32)
cargo run --bin server
```

The admin token allows everything. Use it to make a token for each agent, limited to the agent's branch:

```sh
export REDISCLI_AUTH=$TORTOISE_ADMIN_TOKEN
redis-cli -p 8089 BRANCH.CREATE try-1
redis-cli -p 8089 TOKEN.CREATE try-1 WRITE EXPIRESIN 3600
```

The answer has the token, which starts with `tortoise_`, its id, and what it allows. The agent then connects to `redis://:{token}@127.0.0.1:8089`, and works on its branch. The server only stores a hash, so this is the only time you see the token.

`TOKEN.CREATE branch READ | WRITE [EXPIRESIN seconds]` takes:

- The one branch that the token works for, which has to exist, or `*` for all of them.
- `READ`, or `WRITE` for both reading and writing.
- The seconds until the token stops working. Leave them out for a token that works until you revoke it.

| A token for | allows |
| --- | --- |
| One branch, `READ` | Reading that branch's keys and its changes. |
| One branch, `WRITE` | Also storing and deleting keys in that branch. Not merging it, since that changes the parent, not refreshing it, since that shows what is in the parent now, and not making or deleting branches, or changing when they expire. |
| `*`, `READ` | Reading every branch, listing them, and previews of merges. |
| `*`, `WRITE` | Everything except managing tokens. |

`TOKEN.CREATE`, `TOKEN.LIST` and `TOKEN.REVOKE` need the admin token. Once a token is revoked or has expired, connections that use it are refused at their next command, even if that is still being sent, and idle ones are closed within 30 seconds. Dropping a branch also revokes the tokens limited to it.

To replace the admin token, restart the server with a new one. The other tokens keep working, and are kept in `tokens.json` in the data folder.

## Configure it

Settings are environment variables, and all of them are optional.

| Variable | Default | What it does |
| --- | --- | --- |
| `TORTOISE_ADDR` | `127.0.0.1:8088` | Address and port for [monitoring](#health-and-metrics) over HTTP. |
| `TORTOISE_RESP_ADDR` | `127.0.0.1:8089` | Address and port for clients. Servers on the same machine each need their own two. |
| `TORTOISE_DATA_DIR` | `data` | Folder for the data files. Created if it is missing. |
| `TORTOISE_BACKUP_DIR` | not set | Folder for [backups](#back-up-and-restore). Created if it is missing. |
| `TORTOISE_TLS_CERT` | not set | Certificate chain file, in PEM format. Set it together with the key to use [TLS](#tls). |
| `TORTOISE_TLS_KEY` | not set | Private key file, in PEM format. |
| `TORTOISE_ADMIN_TOKEN` | not set | [Requires tokens](#limit-access), and is the one that allows everything. At least 20 characters. |
| `TORTOISE_ALLOW_NO_AUTH` | `0` | Set to `1` to let other machines reach a server without an admin token. |
| `TORTOISE_RECOVER` | `0` | Set to `1` to open a store with a damaged log. See [Damaged files](#damaged-files). |
| `TORTOISE_MAX_REQUESTS` | `1024` | Commands to work on at once. Any more get `BUSY`. |
| `TORTOISE_VECTOR_MEMORY_MB` | `1024` | How much memory to use for [vectors](#speed-and-memory) that were searched, and for the words in their attributes. |
| `TORTOISE_BLOCK_MEMORY_MB` | `128` | How much memory to use for blocks of data files that were read for single keys, so that reading them again is faster. `0` turns this off. |
| `TORTOISE_RECENT_MEMORY_MB` | `256` | Memory for changes that are not in a data file yet, over all branches together. Above it, Tortoise moves some to data files early, so less memory means more and smaller files. Writes only wait at twice as much. The whole server needs more than this, up to about twice as much when it starts. |
| `TORTOISE_FOLLOW` | not set | Address of the server to be [a live copy](#keep-a-live-copy-on-another-server) of, like `rediss://first.example:8089`, or `redis://` if it has no TLS. |
| `TORTOISE_FOLLOW_TOKEN` | `TORTOISE_ADMIN_TOKEN` | Admin token of that server, if it has another one. |
| `TORTOISE_FOLLOW_CA` | not set | Certificate authority to trust for that server, in PEM format, besides those of the system. |
| `RUST_LOG` | `warn,server=info,`<br>`tortoise_datastore::copying=info` | Log filter. For example, `info` also logs how data files are merged. |

For example:

```sh
TORTOISE_RESP_ADDR=127.0.0.1:9000 TORTOISE_DATA_DIR=/tmp/tortoise cargo run --bin server
```

By default only your own machine can reach the server. To listen on another address, such as `0.0.0.0`, set an admin token, or the server won't start. Use TLS as well, because anyone who can watch the traffic can otherwise read the tokens. If you trust everyone who can reach the server, set `TORTOISE_ALLOW_NO_AUTH=1` instead.

### TLS

With a certificate, both ports only accept TLS. To try it locally, make a self-signed certificate and pass it to the server:

```sh
openssl req -x509 -newkey rsa:2048 -nodes -days 365 -subj '/CN=localhost' \
  -addext 'subjectAltName=DNS:localhost' -keyout key.pem -out cert.pem
TORTOISE_TLS_CERT=cert.pem TORTOISE_TLS_KEY=key.pem cargo run --bin server
redis-cli --tls --cacert cert.pem -h localhost -p 8089 PING
```

Run the last command in a second terminal.

## Run it in production

### In a container

```sh
export TORTOISE_ADMIN_TOKEN=$(openssl rand -hex 32)
docker build -t tortoise .
docker run -d --name tortoise --restart unless-stopped -e TORTOISE_ADMIN_TOKEN \
  -p 127.0.0.1:8088:8088 -p 127.0.0.1:8089:8089 -v tortoise-data:/data tortoise
```

The data is in the volume, and the server doesn't run as root. A folder of your own that you mount at `/data` must be writable for user 10001. The image has its own health check, but Docker only reports the result and doesn't restart an unhealthy container. Kubernetes does, with `/health` as the liveness probe.

The `127.0.0.1` after each `-p` keeps the server reachable from your own machine only. Read the note on TLS above before you change that. In a container the server always needs an [admin token](#limit-access), because it can't tell who can reach it. Keep the token, as you need it for every connection.

### Health and metrics

These are served over HTTP, on a port of their own, because that is what monitoring tools use.

| Request | Result |
| --- | --- |
| `GET /health` | Returns 200, or 503 if changes can't be saved until the server is restarted. |
| `GET /metrics` | Numbers for [Prometheus](https://prometheus.io), without any keys or branch names. With [tokens](#limit-access) on, it needs one that can read `*`, as `Authorization: Bearer {token}`. |

Worth an alert:

- `tortoise_writable` is 0: the log failed, for example because of a broken disk. Restart the server.
- `tortoise_log_write_failures_total` or `tortoise_data_file_failures_total` goes up: often a full disk.
- `tortoise_resp_commands_total` with result `BUSY` or `FAILED` goes up: more commands at once than the server allows, or a problem with the server or its disk.
- `tortoise_resp_command_seconds`, `tortoise_log_write_seconds` and `tortoise_log_rewrite_seconds` show where time goes.
- With a [live copy](#keep-a-live-copy-on-another-server), `tortoise_copies` is lower than it should be, or `tortoise_copy_behind_seconds` stays high: the copy lacks changes that are that old. On the copy, `tortoise_following` is 0 while it isn't connected or not complete yet, and `tortoise_following_silence_seconds` tells for how long it has heard nothing.
- `tortoise_vector_reads_total` keeps going up while `tortoise_vector_memory_bytes` is near its limit: searches read vectors from disk each time. Raise `TORTOISE_VECTOR_MEMORY_MB`.
- `tortoise_block_reads_total` goes up much faster than `tortoise_block_hits_total`: few reads find their block in memory. If `tortoise_block_memory_bytes` is also near its limit and reads are too slow, raise `TORTOISE_BLOCK_MEMORY_MB`. That doesn't help if most keys are read only once, or for values above about 64 KB, which are never kept.

### Overload

Above `TORTOISE_MAX_REQUESTS`, a command gets a `BUSY` error right away and has no effect, so it is safe to send again. The same happens if the large commands that are arriving at one moment, or the transactions that aren't finished, take up too much memory together. `/health` and `/metrics` are still answered.

A client has 30 seconds to send each command, and 10 seconds to send a token after it connects, or is disconnected. Otherwise a connection can stay open and idle. Up to 10,000 clients can be connected, or fewer if the system allows less than 22,000 open files.

### Stopping

On SIGTERM or Ctrl+C the server accepts no new connections, finishes the commands in progress within 8 seconds, and exits. A second signal stops it at once. Either way, and even if it is killed, every change it confirmed is saved.

## Disk space

Data files are compressed with LZ4, a block of about 4 KB at a time, where that saves at least an eighth. In our test, small JSON values took up 39% less space. Embeddings, images and other data that hardly gets smaller are stored as they are. Files from before Tortoise compressed them are only compressed once they are merged with others. Versions from before then refuse to open a store with compressed files, and leave it unchanged. `tortoise_uncompressed_bytes` and `tortoise_data_file_bytes` in the [metrics](#health-and-metrics) show how much is saved.

Deleting keys or overwriting them with much smaller values frees their space in the background, once that is worth rewriting the older files for, which is at about a quarter of their size. Until then the old values stay on disk. They also stay as long as a branch still has them, so delete branches that you no longer need, or let them [expire](#branches).

## Back up and restore

Set `TORTOISE_BACKUP_DIR`, ideally to a folder on another disk. Then ask the running server for a backup:

```sh
redis-cli -p 8089 BACKUP.CREATE
```

It copies the whole store, with all branches, as it is at that moment. The answer comes once the copy is complete and has been read back, and has the name of its folder. That can take longer than some clients wait for an answer by default. `BACKUP.LIST` lists the complete backups, oldest first. With [tokens](#limit-access) on, making a backup needs one that can write to `*`, and listing them one that can read it.

Reads and writes go on during a backup. Each backup is complete on its own. Data files that the backup before has too are stored only once, as hard links, so a backup takes little room if little has changed. `new_bytes` in the answer says how much. The server makes one at a time and never deletes any, so remove old ones yourself, in any order. If the file system has no hard links, each backup takes as much room as the store.

Backups that share a file also share its damage. The server compares each file with the store before it shares it, so a new backup is always good, but keep a copy of some backups on another machine. Most tools for that copy a backup in full, and `rsync -H` keeps what several have in common.

To make them regularly, run the command from cron or a similar tool. A folder that ends in `.partial` belongs to a backup that is running, or that was interrupted by a crash and can be deleted. Stopping the server cancels a backup that takes longer than the other commands in progress may take, and removes its folder.

A backup is a data folder of its own. To restore one:

1. Stop the server.
2. Check the backup. This reads everything in it, and changes nothing.
   ```sh
   cargo run --bin server check backups/20261228T190000.000Z
   ```
3. Copy it to a new folder, so that the backup stays as it is, and start the server with `TORTOISE_DATA_DIR` set to that folder.

`check` also works on the data folder of a stopped server.

Access tokens are not part of a backup, because restoring them could bring back a token that you have revoked since. To keep the current ones, copy `tokens.json` from the old data folder.

## Keep a live copy on another server

A second server can hold a copy that is at most moments behind, to take over if the first one fails. Start it with an empty data folder, the same admin token, and the address of the first server:

```sh
TORTOISE_ADDR=127.0.0.1:9088 TORTOISE_RESP_ADDR=127.0.0.1:9089 TORTOISE_DATA_DIR=copy \
  TORTOISE_FOLLOW=redis://127.0.0.1:8089 cargo run --bin server
```

It logs `Now a copy of` once it has everything. Until then, it answers with what it has so far. After a restart of either server it connects again by itself, and only gets the data files that it lacks.

- **Reads work on the copy, and changes get `READONLY`.** It has the same branches and tokens. Backups can also be made there, to spare the first server.
- **The first server doesn't wait for its copy.** If it fails, the copy can lack the last changes that were confirmed. If you stop it, it first passes on all of them, unless that takes longer than 8 seconds or the copy isn't connected. The log then has a warning.
- **A copy is no backup.** It also gets every mistake, such as a dropped branch.

To let the copy take over:

1. If the first server still runs, stop it, and it passes on what is left. If it doesn't, `INFO` on the copy shows for how long it has heard nothing, as `master_last_io_seconds_ago`.
2. Make sure that the first server won't be started again by itself. Tortoise doesn't check that, and two servers that both take changes can't be brought together again.
3. Restart the copy without `TORTOISE_FOLLOW`, and point the clients to it.
4. To use the first server again, let it follow the new one, with an empty data folder. Keep the old one until you know that nothing in it is missing.

A server never overwrites data of its own to become a copy, and a copy never follows a server that has lost changes. Both say so in the log and leave the data alone. When you upgrade Tortoise, upgrade the copy first.

## Damaged files

The log, `wal.log`, and the data files have checksums, so damage is reported and never returned as data.

- **Interrupted write:** after a crash or a power loss, the end of the log can hold a write that was never confirmed. The server drops it and starts normally. If it can't rule out damage to a confirmed write, it logs a warning and keeps a copy of the log as `wal.damaged.1`.
- **Damaged log:** if anything before the last write is damaged, the server doesn't start, because confirmed changes are missing. [Restore a backup](#back-up-and-restore) if you have one. Otherwise start the server once with `TORTOISE_RECOVER=1`. It skips the damaged parts, logs what it skipped, lets no [branch](#branches) expire any more, because the damaged parts may have given it more time, and keeps the original log as `wal.damaged.1` and data files that it can't place as `sst/N.sst.unused`. [Stored indexes](#find-keys-by-what-is-in-their-values) may miss something afterwards, so they are `BUILDING` until you send the same `INDEX.CREATE` again. The state at the start of the log is stored in parts too, so damage there usually costs only the changes in that part. If the part with the list of data files or with the `main` branch is damaged, or a data file is missing, only a backup helps.
- **Damaged data file:** the server doesn't start if it can't open a file. If only some records in it are damaged, reading those is a `FAILED` error.

## Upgrade from an earlier version

Stop the server, start the new version with the same data folder, and it reads the store as it is. The way data is stored is settled for version 1.0: every later version will read it, and also the stores of all versions before it.

There is no way back once the new version has stored something that the old one doesn't know. The old one then usually refuses to start and changes nothing. Versions from before vectors do open a store that has some, and show them as ordinary keys. Make a [backup](#back-up-and-restore) before you upgrade if you may want to go back.

Earlier versions had an HTTP API instead of the Redis protocol. Clients have to change to the [commands](#commands) above, because HTTP is now only for monitoring.

Keys that start with a NUL character are now reserved. If an earlier version stored any, `KV.SCAN` only lists them with `PREFIX` and that character, and no command can change them, so give them other names before you upgrade.

The first versions also always used TLS with `key.pem` and `cert.pem`, and stored data in the folder the server was started from. To keep that setup:

```sh
TORTOISE_DATA_DIR=. TORTOISE_TLS_CERT=cert.pem TORTOISE_TLS_KEY=key.pem cargo run --bin server
```

The first start converts existing data files to a new format and then removes the old ones. Data files and the log, `wal.log`, both change, and the log now records which files belong to which branch, so never delete it. Earlier versions can't read either, so back up the data folder first if you may want to go back.

If you start an earlier version on the data folder by mistake, it refuses to run, but some versions change the log first and keep the original as `wal.damaged.1`. If this version then reports a damaged log, stop the server and move the newest `wal.damaged.N` back to `wal.log`. `TORTOISE_RECOVER=1` would lose changes in this case.

## Test it

```sh
cargo test
```

With a `redis-server` installed, this also compares Tortoise's answers with Redis.

Pull requests must also pass these checks:

```sh
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo deny check advisories sources  # Known vulnerabilities. Needs `cargo install cargo-deny`.
docker build -t tortoise . && scripts/test-container.sh tortoise
```

[docs/testing.md](docs/testing.md) describes what the tests cover, how to run them for longer, and what to check before a release.

`tests/formats` has stores that earlier versions wrote, which every version must be able to read. If you change what is stored, follow [the rules for that](docs/format.md#changing-the-format).

To measure what branches cost, run `cargo bench --bench branches`.
