# Settings

Settings are environment variables, and all of them are optional. For example:

```sh
TORTOISE_ADDR=127.0.0.1:9000 TORTOISE_DATA_DIR=/tmp/tortoise \
  cargo run --release --bin server
```

## Addresses and files

<div class="filterable" data-label="Filter address and file settings">

| Variable | Default | What it does |
| --- | --- | --- |
| `TORTOISE_ADDR` | `127.0.0.1:8089` | Address and port for clients. |
| `TORTOISE_MONITORING_ADDR` | `127.0.0.1:8088` | Address and port for [monitoring](monitoring.md) over HTTP. Servers on the same machine each need their own two. |
| `TORTOISE_DATA_DIR` | `data` | Folder for the data files. Created if it is missing. |
| `TORTOISE_BACKUP_DIR` | not set | Folder for [backups](backups.md). Created if it is missing. |

</div>

## Security

<div class="filterable" data-label="Filter security settings">

| Variable | Default | What it does |
| --- | --- | --- |
| `TORTOISE_TLS_CERT` | not set | Certificate chain file, in PEM format. Set it together with the key to use [TLS](operations.md#tls). |
| `TORTOISE_TLS_KEY` | not set | Private key file, in PEM format. |
| `TORTOISE_ADMIN_TOKEN` | not set | [Requires tokens](access.md), and is the one that allows everything. At least 20 characters. |
| `TORTOISE_ALLOW_NO_AUTH` | `0` | Set to `1` to let other machines reach a server without an admin token. |

</div>

## Memory and load

<div class="filterable" data-label="Filter memory and load settings">

| Variable | Default | What it does |
| --- | --- | --- |
| `TORTOISE_MAX_REQUESTS` | `1024` | Commands to work on at once. Any more get `BUSY`. |
| `TORTOISE_VECTOR_MEMORY_MB` | `1024` | How much memory to use for [vectors](vectors.md#speed-and-memory) that were searched, and for the words in their attributes. |
| `TORTOISE_BLOCK_MEMORY_MB` | `128` | How much memory to use for blocks of data files that were read, so that reading them again is faster. Scans use them too, but never push out what single reads keep. `0` turns this off. |
| `TORTOISE_RECENT_MEMORY_MB` | `256` | Memory for changes that are not in a data file yet, over all branches together. Above it, Tortoise moves some to data files early, so less memory means more and smaller files. Writes only wait at twice as much. The whole server needs more than this, up to about twice as much when it starts. |

</div>

## Live copy

<div class="filterable" data-label="Filter live-copy settings">

| Variable | Default | What it does |
| --- | --- | --- |
| `TORTOISE_FOLLOW` | not set | Address of the server to be [a live copy](live-copy.md) of, like `tortoises://first.example:8089`, or `tortoise://` if it has no TLS. |
| `TORTOISE_FOLLOW_TOKEN` | `TORTOISE_ADMIN_TOKEN` | Admin token of that server, if it has another one. |
| `TORTOISE_FOLLOW_CA` | not set | Certificate authority to trust for that server, in PEM format, besides those of the system. |

</div>

## Repair and logs

<div class="filterable" data-label="Filter repair and log settings">

| Variable | Default | What it does |
| --- | --- | --- |
| `TORTOISE_RECOVER` | `0` | Set to `1` to open a store with a damaged log. See [Damaged files](recovery.md#open-a-store-with-a-damaged-log). |
| `RUST_LOG` | `warn,server=info,`<br>`tortoise_datastore::copying=info` | Log filter. For example, `info` also logs how data files are merged. |

</div>

Settings of the command line tool are described in [Connect](connect.md#from-the-command-line).
