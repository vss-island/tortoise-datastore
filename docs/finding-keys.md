# Find keys by a field

If your values are JSON objects, you can find keys by what is in a field, and not just by their names.

## Find them

```sh
tortoise SET note:1 '{"title":"Soup","tags":["food","winter"]}'
# OK
tortoise SET note:2 '{"title":"Skiing","tags":["winter"]}'
# OK
tortoise KV.SCAN PREFIX note: WHERE tags food
# {
#   "next": null,
#   "items": [
#     {
#       "key": "note:1",
#       "value": "{\"title\":\"Soup\",\"tags\":[\"food\",\"winter\"]}",
#       "version": "1a2c9e5f9a5-22b972a7"
#     }
#   ]
# }
```

This finds a key if the field holds the text, or a list that has it. `WHERE` combines with the other options of [`KV.SCAN`](commands-keys.md#kvscan), and works the same in branches. A scan can have one `WHERE`.

| In the JSON | Found with |
| --- | --- |
| `"tags": "food"`, or `"tags": ["food", "winter"]` | `WHERE tags food`, with the same case |
| `"size": 12` | `WHERE size 12` |
| `"done": true` | `WHERE done true` |
| Other numbers, `null`, and what is inside of nested objects or lists | Nothing |

You don't have to set up anything. Tortoise makes an index the first time that it needs one, and keeps it in memory, so writes don't get slower. For a million small values:

| Scan | Takes |
| --- | --- |
| The first one for a field, also after a restart | About half a second, because it reads all values in its range |
| Later ones | About 2 milliseconds, because they only read the blocks with matches and what is new |

These indexes have 64 MB together. Those that weren't used for a while make room for others, and are made again when they are needed.

## Store an index

If the first scan is too slow for you, or the indexes don't fit in memory, store the index:

```sh
tortoise INDEX.CREATE tags PREFIX note:
# true
```

Every write then also saves what it changes in the index. `KV.SCAN` uses it for ranges within that prefix, right after a restart too.

- **Cost:** writes take longer, and the index needs space. With three tags for each value of about 130 bytes, we measured 43,000 new keys per second instead of 113,000, and 1.3 to 2.6 times the disk space.
- **Branches:** an index belongs to one branch, and branches made from it later start with it. Merges keep it up to date, but don't bring over an index that only the other branch has. `BRANCH.REFRESH` gives the branch the indexes of its parent in place of its own. A branch can have 16 indexes.
- **Many entries:** a single write that would add very many entries makes shorter ones for some keys, which lookups for any text of the field then have to check too.
- **Interrupted:** if making or dropping an index is interrupted, `INDEX.LIST` shows it as `BUILDING` or `DROPPING`, and the same command finishes it.

> [!TIP]
> Not sure which to use? Start with lazy scans — they add zero write overhead. Only create a stored index if cold-start scans or the `64 MB` cache limit become a bottleneck. See [Architecture: Vectors, BM25 & field indexes](architecture-indexes.md#json-field-indexes-indexrs--stored_indexrs) for details.
