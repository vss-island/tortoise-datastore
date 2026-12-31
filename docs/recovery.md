# Damaged files and upgrades

## The server doesn't start

The log, `wal.log`, and the data files have checksums, so damage is reported and never returned as data. The message at the start says what is wrong.

| What is damaged | What happens | What to do |
| --- | --- | --- |
| The end of the log, after a crash or a power loss | The server drops the last write, which was never confirmed, and starts normally. If it can't rule out damage to a confirmed write, it logs a warning and keeps a copy of the log as `wal.damaged.1`. | Nothing, or read the warning |
| The log before its last write | The server doesn't start, because confirmed changes are missing. | [Restore a backup](backups.md#restore-a-backup). If you have none, [open the store anyway](#open-a-store-with-a-damaged-log). |
| The list of data files or the `main` branch in the log, or a data file is missing | The server doesn't start. | Restore a backup. Nothing else helps. |
| A data file that can't be opened | The server doesn't start. | Restore a backup |
| Some records in a data file | The server starts, and reading those records is a `FAILED` error. | Restore a backup |

To look for damage without starting the server, use [`check`](backups.md#restore-a-backup).

## Open a store with a damaged log

Without a backup, start the server once with `TORTOISE_RECOVER=1`. It then:

- skips the damaged parts, and logs what it skipped
- keeps the original log as `wal.damaged.1`, and data files that it can't place as `sst/N.sst.unused`
- lets no [branch](branches.md#let-branches-expire) expire any more, because the damaged parts may have given it more time

[Stored indexes](finding-keys.md#store-an-index) may miss something afterwards, so they are `BUILDING` until you send the same `INDEX.CREATE` again.

The state at the start of the log is stored in parts, so damage there usually costs only the changes in that part.

## Upgrade from an earlier version

Stop the server, start the new version with the same data folder, and it reads the store as it is. There is no release yet, so the way data is stored can still change, and a later version may not read it. From version 1.0 on, every version will read the stores of all earlier releases.

There is no way back once the new version has stored something that the old one doesn't know. The old one then usually refuses to start and changes nothing. Versions from before vectors do open a store that has some, and show them as ordinary keys. So make a [backup](backups.md) before you upgrade.

## Upgrade from much older builds

This only matters if your store or your clients are from before 31 December 2026.

Earlier versions had an HTTP API, which is now only for monitoring, so clients have to change to the [commands](commands.md). Later, `TORTOISE_ADDR` was the address for monitoring, and `TORTOISE_RESP_ADDR` the one for clients. They are now `TORTOISE_MONITORING_ADDR` and `TORTOISE_ADDR`, and the server refuses to start if the old name is set. `TORTOISE_FOLLOW` starts with `tortoise://` or `tortoises://` instead of `redis://` or `rediss://`, and `resp_` is gone from the names of the metrics. A [live copy](live-copy.md) gets no changes until both servers have the new version.

Keys that start with a NUL character are now reserved. If an earlier version stored any, `KV.SCAN` only lists them with `PREFIX` and that character, and no command can change them, so give them other names before you upgrade.

The first versions also always used TLS with `key.pem` and `cert.pem`, and stored data in the folder the server was started from. To keep that setup:

```sh
TORTOISE_DATA_DIR=. TORTOISE_TLS_CERT=cert.pem TORTOISE_TLS_KEY=key.pem cargo run --release --bin server
```

The first start converts existing data files to a new format and then removes the old ones. Data files and the log, `wal.log`, both change, and the log now records which files belong to which branch, so never delete it. Earlier versions can't read either, so back up the data folder first if you may want to go back.

If you start an earlier version on the data folder by mistake, it refuses to run, but some versions change the log first and keep the original as `wal.damaged.1`. If this version then reports a damaged log, stop the server and move the newest `wal.damaged.N` back to `wal.log`. `TORTOISE_RECOVER=1` would lose changes in this case.
