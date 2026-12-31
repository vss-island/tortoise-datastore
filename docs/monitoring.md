# Monitoring

The server answers monitoring tools over HTTP, on a port of its own: `http://127.0.0.1:8088` unless you [set another one](settings.md).

## Health and metrics

| Request | Result |
| --- | --- |
| `GET /health` | 200, or 503 if changes can't be saved until the server is restarted |
| `GET /metrics` | Numbers for [Prometheus](https://prometheus.io), without any keys or branch names |

With [tokens](access.md) on, `/metrics` needs one that can read `*`, as `Authorization: Bearer {token}`. `/health` never needs one.

## What to alert on

| Metric | When | What it means |
| --- | --- | --- |
| `tortoise_writable` | is 0 | The log failed, for example because of a broken disk. Restart the server. |
| `tortoise_log_write_failures_total`, `tortoise_data_file_failures_total` | goes up | Often a full disk. |
| `tortoise_commands_total` with result `BUSY` or `FAILED` | goes up | More commands at once than the server allows, or a problem with the server or its disk. |

With a [live copy](live-copy.md), also:

| Metric | When | What it means |
| --- | --- | --- |
| `tortoise_copies` | is lower than it should be | A copy isn't connected. |
| `tortoise_copy_behind_seconds` | stays high | The copy lacks changes that are that old. |
| `tortoise_following`, on the copy | is 0 | It isn't connected, or not complete yet. |
| `tortoise_following_silence_seconds`, on the copy | goes up | For how long it has heard nothing. |

## If something is slow

`tortoise_command_seconds`, `tortoise_log_write_seconds` and `tortoise_log_rewrite_seconds` show where time goes.

**Vector searches.** If `tortoise_vector_reads_total` keeps going up while `tortoise_vector_memory_bytes` is near its limit, searches read vectors from disk each time. Raise `TORTOISE_VECTOR_MEMORY_MB`.

**Reads of single keys.** If `tortoise_block_reads_total` goes up much faster than `tortoise_block_hits_total`, few reads find their block in memory. If `tortoise_block_memory_bytes` is also near its limit, raise `TORTOISE_BLOCK_MEMORY_MB`. That doesn't help if most keys are read only once, or for values above about 64 KB, which are never kept.

## Overload

A command gets a `BUSY` error right away if:

- the server is already working on `TORTOISE_MAX_REQUESTS` commands
- the large commands that are arriving at that moment, or the [transactions](redis.md#transactions) that aren't finished, take up too much memory together
- clients don't read the answers that they have asked for, and these take up too much memory

The command has had no effect then, so it is safe to send again a little later. `/health` and `/metrics` are still answered.

A client has 30 seconds to send each command, and 10 seconds to send a token after it connects, or is disconnected. Otherwise a connection can stay open and idle. Up to 10,000 clients can be connected, or fewer if the system allows less than 22,000 open files.
