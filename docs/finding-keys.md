# Find keys and hear about changes

## Find keys by what is in their values

`KV.SCAN` with `WHERE` only lists keys whose value is a JSON object with a certain text in a field, or in the list that the field holds:

```sh
tortoise SET note:1 '{"title":"Soup","tags":["food","winter"]}'
tortoise KV.SCAN PREFIX note: WHERE tags food
```

The text must be the same, with the same case. Whole numbers, `true` and `false` match as they are written in JSON, such as `WHERE size 12`. Other numbers, `null` and what is inside of nested objects or lists never match. A scan can have one `WHERE`.

`WHERE` combines with the other options, and works the same in branches.

Nothing has to be set up: Tortoise makes an index the first time that it needs one, and keeps it in memory, up to 64 MB for all of them. Writes don't get slower. The first scan for a field reads all values in its range, about half a second for a million small ones, and so does the first one after a restart. Later scans only read the blocks with matches and what is new, which took about 2 milliseconds for the same values. If the indexes don't all fit in memory, those that weren't used for a while are made again when needed.

### Stored indexes

If the first scan is too slow, or the indexes don't fit in memory, store the index:

```sh
tortoise INDEX.CREATE tags PREFIX note:
```

Every write then also saves what it changes in the index, and `KV.SCAN` uses it for ranges within that prefix, right after a restart too.

- **Cost:** writes take longer, and the index needs space. With three tags for each value of about 130 bytes, we measured 43,000 new keys per second instead of 113,000, and 1.3 to 2.6 times the disk space.
- **Branches:** an index belongs to one branch, and branches made from it later start with it. Merges keep it up to date, but don't bring over an index that only the other branch has. `BRANCH.REFRESH` gives the branch the indexes of its parent in place of its own. A branch can have 16 indexes.
- **Many entries:** a single write that would add very many entries makes shorter ones for some keys, which lookups for any text of the field then have to check too.
- **Interrupted:** if making or dropping one is interrupted, `INDEX.LIST` shows it as `BUILDING` or `DROPPING`, and the same command finishes it.

## Hear about changes

An agent that works with others can wait for them, and doesn't have to read the same keys again and again. `KV.CHANGES` returns a position. With `SINCE` and that position, it returns the keys of the branch that were set or deleted after it, and a new position to go on from. With `WAIT`, it answers as soon as there is such a key, and with an empty list if none comes in that time, which can be up to an hour:

```python
import tortoise_client
from tortoise_client import TortoiseError

# Must wait for longer than WAIT below.
store = tortoise_client.connect("tortoise://127.0.0.1:8089", text=True, timeout=90)

def follow(prefix):
    """Yields what each key with this prefix is now, and again whenever that changes."""
    position = None
    while True:
        if position is None:
            position = store.call("KV.CHANGES")["position"]
            start = ""
            while start is not None:
                page = store.call("KV.SCAN", "PREFIX", prefix, "START", start)
                yield from ((item["key"], item["value"]) for item in page["items"])
                start = page["next"]
        try:
            news = store.call("KV.CHANGES", "SINCE", position, "PREFIX", prefix, "WAIT", 60_000)
        except TortoiseError as error:
            if error.code != "OLDPOSITION":
                raise
            position = None
            continue
        position = news["position"]
        if news["keys"]:
            yield from zip(news["keys"], store.call("MGET", *news["keys"]))
```

First get a position and then read, as above, and you miss nothing, also if the connection breaks in between. A key that changed several times is listed once, and you can hear about a change that you have already seen. `LIMIT` works as in `KV.SCAN`, and the position is then that of the last key in the answer. Merging a branch counts as changing the keys in its parent. A vector is listed as its set and its element, but not if there is a `PREFIX`.

The server keeps the latest changes in memory, up to 16 MB for all branches together, and from the first `KV.CHANGES` on. If it can't tell what changed, the answer is the error `OLDPOSITION`: after a restart or on another server, if there were too many changes since, or if the branch was made or refreshed since. Then get a new position and read again. While the Python client waits, other threads can't use the same connection, so give it one of its own as above. A command that waits doesn't count towards [the limit for requests](operations.md#overload).
