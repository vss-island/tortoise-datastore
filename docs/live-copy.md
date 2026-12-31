# Keep a live copy

A second server can follow the first one and hold a copy that is at most moments behind. The copy answers reads, and can take over if the first server fails.

## Start a copy

Start the second server with an empty data folder, the same admin token, and the address of the first server. To try it on one machine, give it other ports:

```sh
TORTOISE_ADDR=127.0.0.1:9089 TORTOISE_MONITORING_ADDR=127.0.0.1:9088 TORTOISE_DATA_DIR=copy \
  TORTOISE_FOLLOW=tortoise://127.0.0.1:8089 cargo run --release --bin server
```

It logs `Now a copy of` once it has everything. Until then, it answers with what it has so far. After a restart of either server it connects again by itself, and only gets the data files that it lacks.

## What to expect

- **Reads work on the copy, and changes get `READONLY`.** It has the same branches and tokens. You can also make backups there, to spare the first server.
- **The first server doesn't wait for its copy.** If it fails, the copy can lack the last changes that were confirmed. If you stop it, it first passes on all of them, unless that takes longer than 8 seconds or the copy isn't connected. The log then has a warning.
- **A copy is no backup.** It also gets every mistake, such as a dropped branch.
- **It doesn't take over by itself.** You decide that.

## Let the copy take over

1. If the first server still runs, stop it, and it passes on what is left. If it doesn't run, `tortoise_following_silence_seconds` in [the metrics](monitoring.md) of the copy shows for how long it has heard nothing.
2. Make sure that the first server won't be started again by itself. Tortoise doesn't check that, and two servers that both take changes can't be brought together again.
3. Restart the copy without `TORTOISE_FOLLOW`, and point the clients to it.
4. To use the first server again, let it follow the new one, with an empty data folder. Keep the old folder until you know that nothing in it is missing.

A server never overwrites data of its own to become a copy, and a copy never follows a server that has lost changes. Both say so in the log and leave the data alone.

When you upgrade Tortoise, upgrade the copy first.
