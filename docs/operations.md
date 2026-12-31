# Run Tortoise

- [Configure it](#configure-it)
- [TLS](#tls)
- [In a container](#in-a-container)
- [Health and metrics](#health-and-metrics)
- [Overload](#overload)
- [Stopping](#stopping)
- [Disk space](#disk-space)
- [Large stores](#large-stores)

Before others depend on a server:

1. Set an [admin token](access.md), and give each agent a token of its own.
2. Use [TLS](#tls) if anyone but your own machine can reach it.
3. Set `TORTOISE_BACKUP_DIR`, and [make backups](recovery.md#back-up-and-restore) regularly.
4. Watch [the metrics](#health-and-metrics).
5. Let branches [expire](branches.md#let-branches-expire), so that forgotten ones don't fill the disk.

## Configure it

Settings are environment variables, and all of them are optional.

| Variable | Default | What it does |
| --- | --- | --- |
| `TORTOISE_ADDR` | `127.0.0.1:8089` | Address and port for clients. |
| `TORTOISE_MONITORING_ADDR` | `127.0.0.1:8088` | Address and port for [monitoring](#health-and-metrics) over HTTP. Servers on the same machine each need their own two. |
| `TORTOISE_DATA_DIR` | `data` | Folder for the data files. Created if it is missing. |
| `TORTOISE_BACKUP_DIR` | not set | Folder for [backups](recovery.md#back-up-and-restore). Created if it is missing. |
| `TORTOISE_TLS_CERT` | not set | Certificate chain file, in PEM format. Set it together with the key to use [TLS](#tls). |
| `TORTOISE_TLS_KEY` | not set | Private key file, in PEM format. |
| `TORTOISE_ADMIN_TOKEN` | not set | [Requires tokens](access.md), and is the one that allows everything. At least 20 characters. |
| `TORTOISE_ALLOW_NO_AUTH` | `0` | Set to `1` to let other machines reach a server without an admin token. |
| `TORTOISE_RECOVER` | `0` | Set to `1` to open a store with a damaged log. See [Damaged files](recovery.md#damaged-files). |
| `TORTOISE_MAX_REQUESTS` | `1024` | Commands to work on at once. Any more get `BUSY`. |
| `TORTOISE_VECTOR_MEMORY_MB` | `1024` | How much memory to use for [vectors](vectors.md#speed-and-memory) that were searched, and for the words in their attributes. |
| `TORTOISE_BLOCK_MEMORY_MB` | `128` | How much memory to use for blocks of data files that were read for single keys, so that reading them again is faster. `0` turns this off. |
| `TORTOISE_RECENT_MEMORY_MB` | `256` | Memory for changes that are not in a data file yet, over all branches together. Above it, Tortoise moves some to data files early, so less memory means more and smaller files. Writes only wait at twice as much. The whole server needs more than this, up to about twice as much when it starts. |
| `TORTOISE_FOLLOW` | not set | Address of the server to be [a live copy](recovery.md#keep-a-live-copy-on-another-server) of, like `tortoises://first.example:8089`, or `tortoise://` if it has no TLS. |
| `TORTOISE_FOLLOW_TOKEN` | `TORTOISE_ADMIN_TOKEN` | Admin token of that server, if it has another one. |
| `TORTOISE_FOLLOW_CA` | not set | Certificate authority to trust for that server, in PEM format, besides those of the system. |
| `RUST_LOG` | `warn,server=info,`<br>`tortoise_datastore::copying=info` | Log filter. For example, `info` also logs how data files are merged. |

For example:

```sh
TORTOISE_ADDR=127.0.0.1:9000 TORTOISE_DATA_DIR=/tmp/tortoise cargo run --release --bin server
```

### Listen on other addresses

By default only your own machine can reach the server. To listen on another address, such as `0.0.0.0`, set an admin token, or the server won't start. Use TLS as well, because anyone who can watch the traffic can otherwise read the tokens. If you trust everyone who can reach the server, set `TORTOISE_ALLOW_NO_AUTH=1` instead.

## TLS

With a certificate, both ports only accept TLS. To try it locally, make a self-signed certificate and pass it to the server:

```sh
openssl req -x509 -newkey rsa:2048 -nodes -days 365 -subj '/CN=localhost' \
  -addext 'subjectAltName=DNS:localhost' -keyout key.pem -out cert.pem
TORTOISE_TLS_CERT=cert.pem TORTOISE_TLS_KEY=key.pem cargo run --release --bin server
TORTOISE_CA=cert.pem tortoise -u tortoises://localhost PING
```

Run the last command in a second terminal.

## In a container

```sh
export TORTOISE_ADMIN_TOKEN=$(openssl rand -hex 32)
docker build -t tortoise .
docker run -d --name tortoise --restart unless-stopped -e TORTOISE_ADMIN_TOKEN \
  -p 127.0.0.1:8088:8088 -p 127.0.0.1:8089:8089 -v tortoise-data:/data tortoise
```

The data is in the volume, and the server doesn't run as root. A folder of your own that you mount at `/data` must be writable for user 10001. The image has its own health check, but Docker only reports the result and doesn't restart an unhealthy container. Kubernetes does, with `/health` as the liveness probe.

The `127.0.0.1` after each `-p` keeps the server reachable from your own machine only. Read [the note on other addresses](#listen-on-other-addresses) before you change that. In a container the server always needs an [admin token](access.md), because it can't tell who can reach it. Keep the token, as you need it for every connection.

The image also has [the command line tool](commands.md#from-the-command-line):

```sh
docker exec -e TORTOISE_TOKEN=$TORTOISE_ADMIN_TOKEN tortoise tortoise SET user:1 Ada
```

## Health and metrics

These are served over HTTP, on a port of their own, because that is what monitoring tools use.

| Request | Result |
| --- | --- |
| `GET /health` | Returns 200, or 503 if changes can't be saved until the server is restarted. |
| `GET /metrics` | Numbers for [Prometheus](https://prometheus.io), without any keys or branch names. With [tokens](access.md) on, it needs one that can read `*`, as `Authorization: Bearer {token}`. |

Worth an alert:

- `tortoise_writable` is 0: the log failed, for example because of a broken disk. Restart the server.
- `tortoise_log_write_failures_total` or `tortoise_data_file_failures_total` goes up: often a full disk.
- `tortoise_commands_total` with result `BUSY` or `FAILED` goes up: more commands at once than the server allows, or a problem with the server or its disk.
- `tortoise_command_seconds`, `tortoise_log_write_seconds` and `tortoise_log_rewrite_seconds` show where time goes.
- With a [live copy](recovery.md#keep-a-live-copy-on-another-server), `tortoise_copies` is lower than it should be, or `tortoise_copy_behind_seconds` stays high: the copy lacks changes that are that old. On the copy, `tortoise_following` is 0 while it isn't connected or not complete yet, and `tortoise_following_silence_seconds` tells for how long it has heard nothing.
- `tortoise_vector_reads_total` keeps going up while `tortoise_vector_memory_bytes` is near its limit: searches read vectors from disk each time. Raise `TORTOISE_VECTOR_MEMORY_MB`.
- `tortoise_block_reads_total` goes up much faster than `tortoise_block_hits_total`: few reads find their block in memory. If `tortoise_block_memory_bytes` is also near its limit and reads are too slow, raise `TORTOISE_BLOCK_MEMORY_MB`. That doesn't help if most keys are read only once, or for values above about 64 KB, which are never kept.

## Overload

Above `TORTOISE_MAX_REQUESTS`, a command gets a `BUSY` error right away and has no effect, so it is safe to send again. The same happens if the large commands that are arriving at one moment, or the [transactions](redis.md#transactions) that aren't finished, take up too much memory together, or the answers that clients have asked for but don't read. `/health` and `/metrics` are still answered.

A client has 30 seconds to send each command, and 10 seconds to send a token after it connects, or is disconnected. Otherwise a connection can stay open and idle. Up to 10,000 clients can be connected, or fewer if the system allows less than 22,000 open files.

## Stopping

On SIGTERM or Ctrl+C the server accepts no new connections, finishes the commands in progress within 8 seconds, and exits. A second signal stops it at once. Either way, and even if it is killed, every change it confirmed is saved.

## Disk space

Data files are compressed with LZ4, a block of about 4 KB at a time, where that saves at least an eighth. In our test, small JSON values took up 39% less space. Embeddings, images and other data that hardly gets smaller are stored as they are. `tortoise_uncompressed_bytes` and `tortoise_data_file_bytes` in the [metrics](#health-and-metrics) show how much is saved.

Deleting keys or overwriting them with much smaller values frees their space in the background, once that is worth rewriting the older files for, which is at about a quarter of their size. Until then the old values stay on disk. They also stay as long as a branch still has them, so delete branches that you no longer need, or let them [expire](branches.md).

Merging data files needs room for the new file until the old ones are deleted, at times for nearly all data again. If the disk doesn't have that much left, Tortoise stops the merge in time, leaves the files as they are, and logs a warning. It tries again later. Everything still works, but reads get slower the more files there are, and old values stay on disk.

## Large stores

We filled a store with 2 billion small rows, with keys of 15 characters and values of 11, on a machine with 4 cores and 15 GB of memory.

| | 1 billion rows | 2 billion rows |
| --- | --- | --- |
| Disk | 22 GB | 45 GB |
| Memory between merges | 2.3 GB | 4.4 GB |
| Reading single random keys, with 16 clients | 34,000 a second | 32,000 a second |
| Starting | 1.7 seconds | 3 seconds |

Writing went at about 200,000 to 400,000 rows a second all the way, in commands of 1,000 rows from 4 clients. Slower times were while other programs ran on the same machine.

Plan memory by the number of keys: about 2 GB for each billion, besides the memory that the settings above allow. It is for the filters and block lists of the data files, which are always in memory. While files are merged, the new file needs memory of its own, so we saw up to 7 GB. The disk had 60 GB, too little for a copy of all data, so the largest files weren't merged at the end.
