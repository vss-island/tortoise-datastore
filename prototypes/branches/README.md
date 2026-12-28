# Prototype: thousands of cheap branches

This tests one question before the real engine is changed: can a key-value store have thousands of
branches that are created almost instantly, without making reads slower? In this prototype it can.

It is separate from the server and isn't meant for real data.

## How it works

A branch is two pointers: a list of immutable, sorted files, and a map in memory with the newer changes.

- **Creating a branch** copies the two pointers, however large the parent is.
- **Writing** copies only the few parts of the map on the way to the key (a persistent B-tree, from the
  `imbl` crate). Other branches keep the old parts.
- **Reading** looks in the branch's own map and files. There is no chain of parents to follow.
- **Merging** compares the branch with the state it started from, and skips what they share. If the parent
  has changed the same key differently, nothing is merged and the keys are returned.
- **Dropping** a branch deletes the files that no other branch uses.
- **One log** serves all branches, so one sync can confirm the writes of many.

## Results

`cargo bench`, one run on a cloud machine, one million records with 100-byte values. Times are median / 99th
percentile in microseconds. Each branch has 100 changes of its own.

| Branches | Create | Read one record | Scan 100 records | Memory |
| --- | --- | --- | --- | --- |
| none | | 3.8 / 11.5 | 30 / 81 | 29 MB |
| 100 | 0.8 / 23.4 | 5.1 / 16.8 | 29 / 54 | 29 MB |
| 1,000 | 0.6 / 3.0 | 5.7 / 18.1 | 29 / 54 | 29 MB |
| 10,000 | 0.4 / 2.0 | 6.9 / 21.5 | 40 / 82 | 241 MB |

- **Nesting 10,000 deep:** a read takes 6.4 and a scan 48 microseconds.
- **Merging 100 changes** takes 0.7 ms, and dropping a branch 12 microseconds.
- **Reopening** with 10,000 branches takes 1.1 seconds.
- **With every step synced to disk,** 64 threads together get through 10,600 branches a second. Each one is
  created, changed, read and dropped. One thread gets through 1,600.

All of the data fitted in the operating system's cache. Reads that go to the disk will be slower, with or
without branches.

## Tests

`cargo test` compares the store with plain copied maps: random writes, branches, merges, conflicts, drops,
compactions and restarts. It also cuts the log at 1,000 random points and checks that the store comes back in a
state it really had. It doesn't kill a running process or cut the power.

## What it leaves out

- **The log is never shortened.** It grows forever, and reopening replays all of it. The real engine needs a
  saved list of files for each branch.
- **Small changes stay in memory** until a branch has 100,000 of them. Many branches with many changes need a
  way to move the changes of several branches to disk together.
- **Old branches hold on to old files.** If main is compacted while a branch still uses its old files, both
  copies stay on disk. In the worst case every long-lived branch keeps a full copy.
- **Conflicts** are found per key and only reported. There is no way to resolve them yet.
- **Compacting blocks** the branch that is being compacted.
- **Damage in the middle of the log** isn't told apart from a cut-off end, so later entries would be lost.
