# Tortoise data store

A key-value store with cheap branches and an HTTP API, built on a log-structured merge tree. An AI agent, or anyone else, can try changes in a branch, compare them, and then merge or drop the branch.

## Run it

You need [Rust](https://rustup.rs) 1.89 or newer and the OpenSSL development files:

- Debian or Ubuntu: `sudo apt install build-essential pkg-config libssl-dev`
- macOS: `brew install openssl@3 pkg-config`

Then, from a clone of this repository:

```sh
cargo run --bin server
```

The server listens on `http://127.0.0.1:8088` and creates a `data` folder for its files. Stop it with Ctrl+C. To run it as a service, see [Run it in production](#run-it-in-production).

## Try it

Store a value, read it back, list keys, and delete it:

```sh
curl -X PUT http://127.0.0.1:8088/kv/user:1 -d 'Ada'
curl http://127.0.0.1:8088/kv/user:1
curl 'http://127.0.0.1:8088/kv?prefix=user:'
curl -X DELETE http://127.0.0.1:8088/kv/user:1
```

| Request | Result |
| --- | --- |
| `PUT /kv/{key}` | Stores the request body as the value. Returns 204 once it is saved to disk. |
| `GET /kv/{key}` | Returns the value, or 404. |
| `DELETE /kv/{key}` | Returns 204 once the delete is saved to disk, or 404 if the key doesn't exist. |
| `GET /kv` | Lists keys and values in key order. |

Keys and values are UTF-8 text, and anything else gets a 400. Percent-encode special characters in keys. A value can be up to 256 KiB (262,144 bytes), and a larger one gets a 413.

`GET /kv` accepts these query parameters, all optional:

- `prefix`: only keys that start with this text.
- `start`: first key to return, inclusive.
- `end`: stop before this key.
- `limit`: how many to return, from 1 to 1000. The default is 100.

```json
{"items": [{"key": "user:1", "value": "Ada"}], "next": "user:2"}
```

`next` is null on the last page. Otherwise, send it as `start` to get the next page.

## Branches

A branch starts out equal to the branch it is made from, and later changes on either side don't show up on the other. Making one takes the same short time however much data there is, because it copies nothing.

```sh
curl -X PUT http://127.0.0.1:8088/branches/try-1
curl -X PUT http://127.0.0.1:8088/branches/try-1/kv/user:1 -d 'Ada Lovelace'
curl http://127.0.0.1:8088/branches/try-1/changes
curl -X POST http://127.0.0.1:8088/branches/try-1/merge
curl -X DELETE http://127.0.0.1:8088/branches/try-1
```

| Request | Result |
| --- | --- |
| `PUT /branches/{name}` | Makes a branch of `main`, or of another branch with `?from=`. Returns 201, or 409 if the name is taken. |
| `GET /branches` | Lists the branches and what each was made from. |
| `/branches/{name}/kv` | The key-value API above, for this branch. `/kv` is the branch `main`. |
| `GET /branches/{name}/changes` | Lists the keys that the branch changed, with the values before and after. Accepts `start` and `limit`. |
| `POST /branches/{name}/merge` | Makes the branch's changes in the branch it was made from, all at once. |
| `DELETE /branches/{name}` | Deletes the branch and its unmerged changes. |

To keep an agent away from `main`, give it `http://127.0.0.1:8088/branches/try-1` as the address of its store. This prevents mistakes, not attacks.

If both sides set a key to different values, a merge changes nothing and returns 409 with each such key and its values:

```json
{"conflicts": [{"key": "user:1", "base": "Ada", "branch": "Ada Lovelace", "parent": "Ada King"}]}
```

Merge with `?on_conflict=branch` or `?on_conflict=parent` to pick a side for all of them. After a merge the branch stays, and the next merge only looks at later changes. It doesn't pick up what others changed in `main`, so make a new branch for that.

Names have up to 100 letters, digits, dots, dashes and underscores, and can't start with a dot.

## Configure it

Settings are environment variables, and all of them are optional.

| Variable | Default | What it does |
| --- | --- | --- |
| `TORTOISE_ADDR` | `127.0.0.1:8088` | Address and port to listen on. |
| `TORTOISE_DATA_DIR` | `data` | Folder for the data files. Created if it is missing. |
| `TORTOISE_TLS_CERT` | not set | Certificate chain file, in PEM format. Set it together with the key to serve HTTPS. |
| `TORTOISE_TLS_KEY` | not set | Private key file, in PEM format. |
| `TORTOISE_RECOVER` | `0` | Set to `1` to open a store with a damaged log. See [Damaged files](#damaged-files). |
| `TORTOISE_MAX_REQUESTS` | `1024` | Requests to work on at once. Any more get a 503. |
| `RUST_LOG` | `warn,server=info` | Log filter. For example, `info` also logs how data files are merged. |

For example:

```sh
TORTOISE_ADDR=127.0.0.1:9000 TORTOISE_DATA_DIR=/tmp/tortoise cargo run --bin server
```

The server has no authentication. By default only your own machine can reach it. Before you listen on `0.0.0.0`, make sure you trust everyone on the network.

### HTTPS

To try HTTPS locally, make a self-signed certificate and pass it to the server:

```sh
openssl req -x509 -newkey rsa:2048 -nodes -days 365 -subj '/CN=localhost' \
  -addext 'subjectAltName=DNS:localhost' -keyout key.pem -out cert.pem
TORTOISE_TLS_CERT=cert.pem TORTOISE_TLS_KEY=key.pem cargo run --bin server
curl --cacert cert.pem https://localhost:8088/
```

Run the last command in a second terminal.

## Run it in production

### In a container

```sh
docker build -t tortoise .
docker run -d --name tortoise --restart unless-stopped \
  -p 127.0.0.1:8088:8088 -v tortoise-data:/data tortoise
```

The data is in the volume, and the server doesn't run as root. A folder of your own that you mount at `/data` must be writable for user 10001. The image has its own health check, but Docker only reports the result and doesn't restart an unhealthy container. Kubernetes does, with `/health` as the liveness probe.

`-p 127.0.0.1:8088:8088` keeps the server reachable from your own machine only. Read the note on authentication above before you change that.

### Health and metrics

| Request | Result |
| --- | --- |
| `GET /health` | Returns 200, or 503 if changes can't be saved until the server is restarted. |
| `GET /metrics` | Numbers for [Prometheus](https://prometheus.io), without any keys or branch names. |

Worth an alert:

- `tortoise_writable` is 0: the log failed, for example because of a broken disk. Restart the server.
- `tortoise_log_write_failures_total` or `tortoise_data_file_failures_total` goes up: often a full disk.
- `tortoise_http_requests_total` with status 503 goes up: more requests at once than `TORTOISE_MAX_REQUESTS`.
- `tortoise_http_request_seconds`, `tortoise_log_write_seconds` and `tortoise_log_rewrite_seconds` show where time goes.

### Overload

Above `TORTOISE_MAX_REQUESTS`, a request gets a 503 with a `Retry-After` header right away and has no effect, so it is safe to send again. `/health` and `/metrics` are always answered. A client has 30 seconds to send the body of a request, or gets a 408. Up to 10,000 clients can be connected, or fewer if the system allows less than 20,000 open files.

### Stopping

On SIGTERM or Ctrl+C the server accepts no new connections, finishes the requests in progress within 8 seconds, and exits. A second signal stops it at once. Either way, and even if it is killed, every change it confirmed is saved.

## Damaged files

The log, `wal.log`, and the data files have checksums, so damage is reported and never returned as data.

- **Interrupted write:** after a crash or a power loss, the end of the log can hold a write that was never confirmed. The server drops it and starts normally. If it can't rule out damage to a confirmed write, it logs a warning and keeps a copy of the log as `wal.damaged.1`.
- **Damaged log:** if anything before the last write is damaged, the server doesn't start, because confirmed changes are missing. Restore a backup if you have one. Otherwise start the server once with `TORTOISE_RECOVER=1`. It skips the damaged parts, logs what it skipped, and keeps the original log as `wal.damaged.1` and data files that it can't place as `sst/N.sst.unused`. If the start of the log is damaged, or a data file is missing, only a backup helps.
- **Damaged data file:** the server doesn't start if it can't open a file. If only some records in it are damaged, reading those returns a 500.

## Upgrade from an earlier version

Earlier versions always used HTTPS on `0.0.0.0:8088`, with `key.pem` and `cert.pem`, and stored data in the folder the server was started from. To keep that setup:

```sh
TORTOISE_ADDR=0.0.0.0:8088 TORTOISE_DATA_DIR=. \
  TORTOISE_TLS_CERT=cert.pem TORTOISE_TLS_KEY=key.pem cargo run --bin server
```

The first start converts existing data files to a new format and then removes the old ones. Data files and the log, `wal.log`, both change, and the log now records which files belong to which branch, so never delete it. Earlier versions can't read either, so back up the data folder first if you may want to go back.

## Test it

```sh
cargo test
```

Pull requests must also pass these checks:

```sh
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo deny check advisories sources  # Known vulnerabilities. Needs `cargo install cargo-deny`.
docker build -t tortoise . && scripts/test-container.sh tortoise
```

To measure what branches cost, run `cargo bench --bench branches`.
