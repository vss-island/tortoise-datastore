# Commands for keys

A key is text of up to 16 KiB, and a value any bytes up to 4 MiB. Every write is answered once it is saved to disk. Keys don't expire.

`GET`, `SET` and the others without a dot are for simple reads and writes. Those that start with `KV.` also know the version of each key, which [safe updates](safe-updates.md) need.

## Read and write

### GET

```text
GET key
```

Reads a value.

**Answer:** the value, or null if there is no such key.

```sh
tortoise SET user:1 Ada
# OK
tortoise GET user:1
# Ada
tortoise GET user:9
# null
```

### MGET

```text
MGET key ...
```

Reads several values, all from the same moment.

**Answer:** a list with the value of each key in order, or null for those that don't exist.

```sh
tortoise MSET user:1 Ada user:2 Grace
# OK
tortoise MGET user:1 user:2 user:9
# ["Ada","Grace",null]
```

### SET

```text
SET key value [NX | XX]
```

Stores a value, and replaces the one that is there.

| Option | Meaning |
| --- | --- |
| `NX` | Only if the key doesn't exist |
| `XX` | Only if the key exists |

**Answer:** `OK`, or null if the option kept it from storing the value.

```sh
tortoise SET user:1 Ada
# OK
tortoise SET user:1 Bob NX
# null
```

### MSET

```text
MSET key value ...
```

Stores several values. Either all of them are stored or none.

**Answer:** `OK`.

### DEL

```text
DEL key ...
```

Deletes keys. Either all of them are deleted or none.

**Answer:** how many of the keys existed.

```sh
tortoise DEL user:2 user:9
# 1
```

### EXISTS

```text
EXISTS key ...
```

**Answer:** how many of the keys exist.

```sh
tortoise EXISTS user:1 user:9
# 1
```

## Safe updates

### KV.GET

```text
KV.GET key
```

Reads a value together with its version.

**Answer:** `value` and `version`, or null if there is no such key.

```sh
tortoise KV.GET user:1
# {"value":"Ada","version":"1a2c9e5f988-b53dc188"}
```

### KV.SET

```text
KV.SET key value [NX | XX | IFVERSION version]
```

Stores a value and returns its new version.

| Option | Meaning |
| --- | --- |
| `NX` | Only if the key doesn't exist |
| `XX` | Only if the key exists |
| `IFVERSION version` | Only if the key still has this version |

**Answer:** the new version, or null if the option kept it from storing the value.

This changes the key that the example above has read. The second attempt still has the old version, so it does nothing:

```sh
tortoise KV.SET user:1 'Ada L.' IFVERSION 1a2c9e5f988-b53dc188
# 1a2c9e5f9a5-22b972a7
tortoise KV.SET user:1 'Ada K.' IFVERSION 1a2c9e5f988-b53dc188
# null
```

### KV.DEL

```text
KV.DEL key [IFVERSION version]
```

Deletes a key, with `IFVERSION` only if it still has that version.

**Answer:** 1, or 0 if there was no such key. With `IFVERSION`, null if the key has another version or is gone.

### KV.UPDATE

```text
KV.UPDATE [IFVERSION key version | IFMISSING key | IFEXISTS key ...]
          SET key value | DEL key ...
```

Makes all of its changes, if all conditions hold. Otherwise it changes nothing. The conditions come first, and can be about keys that you don't change. Each key can be in one condition and in one change.

| Condition | Holds if |
| --- | --- |
| `IFVERSION key version` | The key still has this version |
| `IFMISSING key` | The key doesn't exist |
| `IFEXISTS key` | The key exists |

**Answer:** a `status`, and more depending on it:

| `status` | Also has |
| --- | --- |
| `UPDATED` | `versions`: the new version for each change in order, or null for a deleted key |
| `REFUSED` | `keys`: those whose condition doesn't hold, each with its `key` and current `version` |

`REFUSED` is an answer and not an error, so check the `status`.

```sh
tortoise KV.UPDATE IFMISSING user:1 SET user:1 Bob
# {"status":"REFUSED","keys":[{"key":"user:1","version":"1a2c9e5f9a5-22b972a7"}]}
tortoise KV.UPDATE IFMISSING user:4 SET user:4 Bob DEL user:3
# {"status":"UPDATED","versions":["1a2c9e5f9b5-cd86f7a0",null]}
```

An update can have up to 1,000 conditions and 1,000 changes, with 4 MiB in total. For more than that, make the changes in a [branch](branches.md) and merge it.

## Find and follow

### KV.SCAN

```text
KV.SCAN [PREFIX text] [START key] [END key] [WHERE field value] [LIMIT count]
```

Lists keys with their values, in the order of the keys.

| Option | Meaning |
| --- | --- |
| `PREFIX text` | Only keys that start with this text |
| `START key` | Begin at this key |
| `END key` | Stop before this key |
| `WHERE field value` | Only keys whose value is a JSON object with this [in one of its fields](finding-keys.md) |
| `LIMIT count` | How many at most, up to 1,000. 100 by default. |

**Answer:** [a page](commands.md#pages) of `items`, each with its `key`, `value` and `version`, and the key that the `next` page starts with.

```sh
tortoise KV.SCAN PREFIX user: LIMIT 1
# {"next":"user:4","items":[{"key":"user:1","value":"Ada L.","version":"1a2c9e5f9a5-22b972a7"}]}
```

### KV.CHANGES

```text
KV.CHANGES [SINCE position] [PREFIX text] [LIMIT count] [WAIT milliseconds]
```

Tells which keys of the branch were changed. Without `SINCE`, it only returns the current position. [Hear about changes](watching.md) shows how to follow keys with it.

| Option | Meaning |
| --- | --- |
| `SINCE position` | What was changed after this position |
| `PREFIX text` | Only keys that start with this text |
| `LIMIT count` | How many keys at most, up to 1,000. 100 by default. |
| `WAIT milliseconds` | If nothing was changed yet, wait for up to this long, at most an hour |

**Answer:** the `keys`, and the `position` to go on from.

If the server no longer knows what changed since that position, it answers with the error `OLDPOSITION`.

```sh
tortoise KV.CHANGES
# {"position":"b1034016e8e3e165-0","keys":[]}
tortoise SET user:5 Edsger
# OK
tortoise KV.CHANGES SINCE b1034016e8e3e165-0
# {"position":"b1034016e8e3e165-1","keys":["user:5"]}
```

## Stored indexes

`KV.SCAN` with `WHERE` works without an index. [Find keys by a field](finding-keys.md#store-an-index) explains when to store one.

### INDEX.CREATE

```text
INDEX.CREATE field [PREFIX text]
```

Stores an index of this field, for all keys, or only for those that start with the text. The index belongs to the branch. A branch can have 16.

**Answer:** true once the index has all values, or false if there is such an index already.

```sh
tortoise INDEX.CREATE tags PREFIX note:
# true
```

### INDEX.LIST

```text
INDEX.LIST
```

**Answer:** the indexes of the branch, each with its `field`, its `prefix`, and its `state`, which is `READY`, `BUILDING` or `DROPPING`.

```sh
tortoise INDEX.LIST
# [{"field":"tags","prefix":"note:","state":"READY"}]
```

### INDEX.DROP

```text
INDEX.DROP field [PREFIX text]
```

Deletes an index. Pass the same prefix that it was made with.

**Answer:** true once the index is gone, or false if there was none.

```sh
tortoise INDEX.DROP tags PREFIX note:
# true
```
