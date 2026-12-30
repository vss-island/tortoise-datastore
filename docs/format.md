# How Tortoise stores data

This is for anyone who changes what is stored, or who needs to read a data folder without Tortoise. The exact layouts are described where they are implemented, so that they stay true.

## The data folder

| File | What it holds | Layout |
| --- | --- | --- |
| `wal.log` | The log: which data files belong to which branch, and every change that isn't in a data file yet. | [wal.rs](../src/datastore/wal.rs) |
| `sst/N.sst` | A data file: records sorted by key. It never changes, and its number is never used again. | [table.rs](../src/datastore/table.rs) |
| `sst/00.sst` | Invalid on purpose. It makes versions without branches refuse the folder. | [tables.rs](../src/datastore/tables.rs) |
| `tokens.json` | The hashes of [API tokens](access.md). Not part of a backup. | [auth.rs](../src/auth.rs) |
| `history.json` | Only there if another store is, or was, a copy of this one, or the other way round: the random name of their common history, and whether this one is the copy. Not part of a backup. | [history.rs](../src/datastore/history.rs) |
| `sst/LOCK` | Keeps a second server out. | |

`wal.damaged.N`, `N.sst.unused` and `N.log.damaged` are originals that were kept when something was damaged. Tortoise doesn't read them.

The log is needed to make sense of the data files. On its own, a data file doesn't say which branch it belongs to, or whether its records are still current.

A copy of a running store has the same log entries and the same data files under the same numbers, see [follow.rs](../src/datastore/follow.rs). So whatever a log entry means must follow from the entries before it alone, and never from the time, a setting or chance. The batches of its log also have the same numbers, except those of the saved state at the start. If they come faster than they can be saved, a copy saves several as one, which has the number of the last and starts with a `joined` entry that says how many there are. So the number that comes next tells how far a copy is, and that it has changes that the other store has lost. If the last batch of a log can't be read and is dropped, the store gets a new name for its history, and keeps the old one with the number of that batch.

Versions before `history.json` ignore that file. If one of them opens a copy and changes it, those changes are lost once the copy follows its source again.

A key is UTF-8 text. New ones have 1 to 16 KiB and don't start with a NUL character, but a store can hold others from before that rule. A value is any bytes: as they are in a data file, and in the log as a JSON string, or as `{"base64": "..."}` if they aren't UTF-8 text.

Keys that start with a NUL character belong to Tortoise, and clients can't use them. The [sets of vectors](../src/datastore/vectors/mod.rs) are such records, and each [vector](../src/datastore/vectors/vector.rs) has the version of its layout in its first bytes.

The records of [stored indexes](../src/datastore/stored_index.rs) have such keys too. Which indexes a branch has is in the log. The other indexes for `KV.SCAN` with `WHERE` are only in memory, see [index.rs](../src/datastore/index.rs), and so are the codes of vectors. Nothing in the data folder depends on those.

## Versions

The first entry of the log has its version, and each data file has one too. A version of Tortoise reads all versions up to its own.

| Log | Data files | What changed |
| --- | --- | --- |
| none | `sst/N.log`, JSON | The first versions. Converted to the current format at the first start. |
| 1 | 1 | Branches. Data files are sorted, have checksums and are read from disk. |
| 2 | 1 | The log is written in batches with checksums. Later, `flush_older` and `refresh` entries were added, and the state at its start was split into parts. |
| 3 | 1 | Values can be any bytes. Later, `flush_base` entries were added, then `expire` entries, and in copies of other stores `joined` ones, and `indexes` entries for branches with stored indexes. |
| 3 | 1 or 2 | Data files can have compressed blocks, and then their version is 2. |

Vectors came after log version 3 and didn't change it, because they are ordinary records for the versions before. Sets that compare vectors by dot product or Euclidean distance came later. They have another `distance` in their definition, which earlier versions don't know, so for them the commands on such a set are errors.

An earlier version would write to a branch without keeping its indexes up to date. It refuses a log with an `indexes` entry, so it can open the store again once all indexes are dropped and the log has been written anew.

Compression didn't need a new version of the log. Earlier versions open every data file in use before they change anything, and refuse the store if one has a version that they don't know. A file in which nothing got smaller is still written as version 1. So an earlier version can open the store until the first file with compressed blocks is written.

A log keeps its version until Tortoise writes it anew, which it does whenever the log has grown enough.

## Version 1.0

Version 1.0 isn't released yet. Until then, the format may still change without following the rules below.

Log version 3 with data files of versions 1 and 2 is the format of Tortoise 1.0, including everything in the table above. The stores in `tests/formats` have all of it between them. It can still grow, by the rules below, but nothing that it has may change its meaning or be dropped.

## Changing the format

1. Every version must read the stores of all earlier ones.
2. An earlier version must either read a store of a later one correctly, or refuse it and leave all files as they are. It must never skip what it doesn't know. An unknown entry in the log makes it refuse. If the log can't show it, because the change is in data files, raise the version of those that have it. If a version that reads the same version of data files could still misread the store, raise the version of the log too.
3. A version skips a vector whose layout it doesn't know, as if it weren't there. So a new layout for vectors must also change the definition of their set, for example with a new field, because an unknown one is an error.
4. Add stores of the new format to `tests/formats`, as described in [formats.rs](../tests/formats.rs), and never change those that are there.
5. Try the second rule with a server built from the version before, also with `TORTOISE_RECOVER=1`, and compare the files before and after.
