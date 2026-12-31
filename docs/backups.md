# Backups

The server makes backups while it runs. Each is a complete copy of the store with all branches, as it was at one moment.

## Make a backup

Set `TORTOISE_BACKUP_DIR` when you start the server, ideally to a folder on another disk. Then ask the running server for a backup:

```sh
tortoise BACKUP.CREATE
# {"name":"20261231T022021.957Z","branches":2,"data_files":0,"bytes":1957,"new_bytes":1957}
```

The answer comes once the copy is complete and has been read back. `name` is its folder. Reads and writes go on meanwhile. For a large store, this can take longer than some clients wait.

With [tokens](access.md) on, making a backup needs a token that can write to `*`, and listing them one that can read it.

## Make them regularly

Run the command from cron or a similar tool. The server makes one backup at a time and never deletes any, so remove old ones yourself, in any order.

**Space.** Data files that the backup before has too are stored only once, as hard links. So a backup takes little room if little has changed, and is still complete on its own. `new_bytes` says how much it takes. If the file system has no hard links, each backup takes as much room as the store.

**Another machine.** Backups that share a file also share its damage. The server compares each file with the store before it shares it, so a new backup is always good. Still, keep a copy of some backups on another machine. Most tools for that copy a backup in full, and `rsync -H` keeps what several have in common.

**Interrupted backups.** A folder that ends in `.partial` belongs to a backup that is running, or that was interrupted by a crash. In the second case, you can delete it. If you stop the server during a backup, it may cancel the backup and remove its folder.

## Restore a backup

A backup is a data folder of its own. To restore one:

1. Stop the server.
2. Check the backup. This reads everything in it, and changes nothing.
   ```sh
   cargo run --release --bin server check backups/20261228T190000.000Z
   ```
3. Copy it to a new folder, so that the backup stays as it is.
4. Start the server with `TORTOISE_DATA_DIR` set to the new folder.

`check` also works on the data folder of a stopped server.

> [!NOTE]
> Access tokens are not part of a backup, because restoring them could bring back a token that you have revoked since. To keep the current ones, copy `tokens.json` from the old data folder.
