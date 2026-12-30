# Backups, live copies and recovery

- [Back up and restore](#back-up-and-restore)
- [Keep a live copy on another server](#keep-a-live-copy-on-another-server)
- [Damaged files](#damaged-files), if the server refuses to start
- [Upgrade from an earlier version](#upgrade-from-an-earlier-version)

## Back up and restore

Set `TORTOISE_BACKUP_DIR`, ideally to a folder on another disk. Then ask the running server for a backup:

```sh
tortoise BACKUP.CREATE
```

It copies the whole store, with all branches, as it is at that moment. The answer comes once the copy is complete and has been read back, and has the name of its folder. That can take longer than some clients wait. `BACKUP.LIST` lists the complete backups, oldest first. With [tokens](access.md) on, making a backup needs one that can write to `*`, and listing them one that can read it.

Reads and writes go on during a backup. Each backup is complete on its own. Data files that the backup before has too are stored only once, as hard links, so a backup takes little room if little has changed. `new_bytes` in the answer says how much. The server makes one at a time and never deletes any, so remove old ones yourself, in any order. If the file system has no hard links, each backup takes as much room as the store.

Backups that share a file also share its damage. The server compares each file with the store before it shares it, so a new backup is always good, but keep a copy of some backups on another machine. Most tools for that copy a backup in full, and `rsync -H` keeps what several have in common.

To make them regularly, run the command from cron or a similar tool. A folder that ends in `.partial` belongs to a backup that is running, or that was interrupted by a crash and can be deleted. Stopping the server cancels a backup that takes longer than the other commands in progress may take, and removes its folder.

### Restore a backup

A backup is a data folder of its own. To restore one:

1. Stop the server.
2. Check the backup. This reads everything in it, and changes nothing.
   ```sh
   cargo run --release --bin server check backups/20261228T190000.000Z
   ```
3. Copy it to a new folder, so that the backup stays as it is, and start the server with `TORTOISE_DATA_DIR` set to that folder.

`check` also works on the data folder of a stopped server.

Access tokens are not part of a backup, because restoring them could bring back a token that you have revoked since. To keep the current ones, copy `tokens.json` from the old data folder.

## Keep a live copy on another server

A second server can hold a copy that is at most moments behind, to take over if the first one fails. Start it with an empty data folder, the same admin token, and the address of the first server:

```sh
TORTOISE_ADDR=127.0.0.1:9089 TORTOISE_MONITORING_ADDR=127.0.0.1:9088 TORTOISE_DATA_DIR=copy \
  TORTOISE_FOLLOW=tortoise://127.0.0.1:8089 cargo run --release --bin server
```

It logs `Now a copy of` once it has everything. Until then, it answers with what it has so far. After a restart of either server it connects again by itself, and only gets the data files that it lacks.

- **Reads work on the copy, and changes get `READONLY`.** It has the same branches and tokens. Backups can also be made there, to spare the first server.
- **The first server doesn't wait for its copy.** If it fails, the copy can lack the last changes that were confirmed. If you stop it, it first passes on all of them, unless that takes longer than 8 seconds or the copy isn't connected. The log then has a warning.
- **A copy is no backup.** It also gets every mistake, such as a dropped branch.

### Let the copy take over

1. If the first server still runs, stop it, and it passes on what is left. If it doesn't, [the metrics](operations.md#health-and-metrics) of the copy show for how long it has heard nothing, as `tortoise_following_silence_seconds`.
2. Make sure that the first server won't be started again by itself. Tortoise doesn't check that, and two servers that both take changes can't be brought together again.
3. Restart the copy without `TORTOISE_FOLLOW`, and point the clients to it.
4. To use the first server again, let it follow the new one, with an empty data folder. Keep the old one until you know that nothing in it is missing.

A server never overwrites data of its own to become a copy, and a copy never follows a server that has lost changes. Both say so in the log and leave the data alone. When you upgrade Tortoise, upgrade the copy first.

## Damaged files

The log, `wal.log`, and the data files have checksums, so damage is reported and never returned as data.

- **Interrupted write:** after a crash or a power loss, the end of the log can hold a write that was never confirmed. The server drops it and starts normally. If it can't rule out damage to a confirmed write, it logs a warning and keeps a copy of the log as `wal.damaged.1`.
- **Damaged log:** if anything before the last write is damaged, the server doesn't start, because confirmed changes are missing. [Restore a backup](#back-up-and-restore) if you have one. Otherwise start the server once with `TORTOISE_RECOVER=1`. It skips the damaged parts, logs what it skipped, lets no [branch](branches.md) expire any more, because the damaged parts may have given it more time, and keeps the original log as `wal.damaged.1` and data files that it can't place as `sst/N.sst.unused`. [Stored indexes](finding-keys.md#find-keys-by-what-is-in-their-values) may miss something afterwards, so they are `BUILDING` until you send the same `INDEX.CREATE` again. The state at the start of the log is stored in parts too, so damage there usually costs only the changes in that part. If the part with the list of data files or with the `main` branch is damaged, or a data file is missing, only a backup helps.
- **Damaged data file:** the server doesn't start if it can't open a file. If only some records in it are damaged, reading those is a `FAILED` error.

## Upgrade from an earlier version

Stop the server, start the new version with the same data folder, and it reads the store as it is. There is no release yet, so the way data is stored can still change, and a later version may not read it. From version 1.0 on, every version will read the stores of all earlier releases.

There is no way back once the new version has stored something that the old one doesn't know. The old one then usually refuses to start and changes nothing. Versions from before vectors do open a store that has some, and show them as ordinary keys. So make a [backup](#back-up-and-restore) before you upgrade.

Earlier versions had an HTTP API, which is now only for monitoring, so clients have to change to the [commands](commands.md). Later, `TORTOISE_ADDR` was the address for monitoring, and `TORTOISE_RESP_ADDR` the one for clients. They are now `TORTOISE_MONITORING_ADDR` and `TORTOISE_ADDR`, and the server refuses to start if the old name is set. `TORTOISE_FOLLOW` starts with `tortoise://` or `tortoises://` instead of `redis://` or `rediss://`, and `resp_` is gone from the names of the metrics. A [live copy](#keep-a-live-copy-on-another-server) gets no changes until both servers have the new version.

Keys that start with a NUL character are now reserved. If an earlier version stored any, `KV.SCAN` only lists them with `PREFIX` and that character, and no command can change them, so give them other names before you upgrade.

The first versions also always used TLS with `key.pem` and `cert.pem`, and stored data in the folder the server was started from. To keep that setup:

```sh
TORTOISE_DATA_DIR=. TORTOISE_TLS_CERT=cert.pem TORTOISE_TLS_KEY=key.pem cargo run --release --bin server
```

The first start converts existing data files to a new format and then removes the old ones. Data files and the log, `wal.log`, both change, and the log now records which files belong to which branch, so never delete it. Earlier versions can't read either, so back up the data folder first if you may want to go back.

If you start an earlier version on the data folder by mistake, it refuses to run, but some versions change the log first and keep the original as `wal.damaged.1`. If this version then reports a damaged log, stop the server and move the newest `wal.damaged.N` back to `wal.log`. `TORTOISE_RECOVER=1` would lose changes in this case.
