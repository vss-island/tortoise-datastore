# Tortoise data store

A key-value store with cheap branches, for [Redis clients](#use-a-redis-client) and over HTTP, built on a log-structured merge tree. An AI agent, or anyone else, can try changes in a branch, compare them, and then merge or drop the branch.

## Run it

You need [Rust](https://rustup.rs) 1.89 or newer and the OpenSSL development files:

- Debian or Ubuntu: `sudo apt install build-essential pkg-config libssl-dev`
- macOS: `brew install openssl@3 pkg-config`

Then, from a clone of this repository:

```sh
cargo run --bin server
```

The server listens on `http://127.0.0.1:8088`, and on `127.0.0.1:8089` for Redis clients. It creates a `data` folder for its files. Stop it with Ctrl+C. To run it as a service, see [Run it in production](#run-it-in-production).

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
| `POST /kv` | [Changes several keys at once](#change-several-keys-at-once). |

Keys are UTF-8 text, and anything else gets a 400. Percent-encode special characters in keys. A value can hold any bytes. In JSON, one that isn't UTF-8 text is an object like `{"base64": "/w=="}` instead of a string. A value can be up to 256 KiB (262,144 bytes), and a larger one gets a 413.

`GET /kv` accepts these query parameters, all optional:

- `prefix`: only keys that start with this text.
- `start`: first key to return, inclusive.
- `end`: stop before this key.
- `limit`: how many to return, from 1 to 1000. The default is 100.

```json
{"items": [{"key": "user:1", "value": "Ada", "version": "1a2be031368-3df5cf7e"}], "next": "user:2"}
```

`next` is null on the last page. Otherwise, send it as `start` to get the next page. A page also ends once its keys and values reach 4 MiB, so it can hold fewer items than `limit` even if more follow.

## Safe updates

When several agents work on the same keys, one can overwrite what another just wrote. These requests prevent that. They work the same way on every branch.

### Change a key only if nobody else did

Every write gives a key a new version. Reading a key returns its version in the `ETag` header, and so does storing it. Send that back in `If-Match`:

```sh
curl -i http://127.0.0.1:8088/kv/user:1
curl -X PUT http://127.0.0.1:8088/kv/user:1 -H 'If-Match: "1a2be031368-3df5cf7e"' -d 'Ada Lovelace'
```

If the key was written or deleted in the meantime, nothing changes and you get a 412. Read the key again and decide what to do.

| Header on `PUT` or `DELETE` | The change is made only if the key |
| --- | --- |
| `If-Match: "{version}"` | still has this version. |
| `If-Match: *` | exists. |
| `If-None-Match: *` | doesn't exist. |

Anything else in these headers gets a 400.

### Change several keys at once

`POST /kv` makes all of its changes or none, even if the server crashes. No other request sees only some of them.

```sh
curl http://127.0.0.1:8088/kv -d '{
  "if": [{"key": "stock", "version": "1a2be031368-1ad5be0d"}, {"key": "order:7", "version": null}],
  "changes": [{"key": "stock", "value": "2"}, {"key": "order:7", "value": "1 book"}, {"key": "cart:7", "value": null}]
}'
```

- `changes`: the new value of each key, or null to delete it. A key can only be listed once.
- `if`: optional. The version that each of these keys must still have, or null if it must not exist. They can be keys that you only read.

It returns the new version of every changed key, or null for the deleted ones:

```json
{"items": [{"key": "stock", "version": "1a2be03138c-1ad5be0d"}, {"key": "order:7", "version": "1a2be03138c-8cdc1683"}, {"key": "cart:7", "version": null}]}
```

If a condition doesn't hold, nothing changes and you get a 412 with the current versions of the keys that are in the way:

```json
{"refused": [{"key": "stock", "version": "1a2be0312f0-6dd28e9b"}]}
```

An update can have up to 1,000 changes and 1,000 conditions, keys of up to 16 KiB, and 256 KiB in total. For more than that, make the changes in a branch and merge it, which is also all or nothing.

If you get no answer or a 500, the change may still have been saved, and sending it again can then get a 412. Read the keys to find out.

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
| `GET /branches/{name}/changes` | Lists the keys that the branch changed, with the values before and after. Accepts `start` and `limit`, and has pages like `GET /kv`. |
| `POST /branches/{name}/merge` | Makes the branch's changes in the branch it was made from, all at once. |
| `POST /branches/{name}/refresh` | Takes in what has changed since in the branch it was made from. The branch keeps its own changes, and the answer has their number. |
| `DELETE /branches/{name}` | Deletes the branch and its unmerged changes. |

To keep an agent away from `main`, give it `http://127.0.0.1:8088/branches/try-1` as the address of its store. On its own this prevents mistakes, not attacks. To enforce it, also give the agent [a token for that branch](#limit-access).

If both sides set a key to different values, a merge or a refresh changes nothing and returns 409 with each such key and its values:

```json
{"conflicts": [{"key": "user:1", "base": "Ada", "branch": "Ada Lovelace", "parent": "Ada King"}], "total": 1}
```

It lists the first 1,000 of them at most, or 4 MiB. `total` is how many there are.

Add `?on_conflict=branch` or `?on_conflict=parent` to pick a side for all of them. A refresh is a good time to do that for a branch that is in use for long, because it changes nothing in the parent, and you can check the result before you merge.

After a merge the branch stays, and the next merge only looks at later changes. It doesn't pick up what others changed in the parent, so refresh it for that.

Names have up to 100 letters, digits, dots, dashes and underscores, and can't start with a dot.

## Use a Redis client

Tortoise speaks the protocol of Redis (RESP, versions 2 and 3) on port 8089, so clients for Redis work in any language. This way does all that the HTTP API does, and it is faster: a connection stays open, and can send many commands without waiting for each answer.

```sh
redis-cli -p 8089 SET user:1 Ada
redis-cli -p 8089 GET user:1
```

```python
import redis

store = redis.from_url("redis://127.0.0.1:8089", decode_responses=True)
store.execute_command("BRANCH.CREATE", "try-1")

agent = redis.from_url("redis://try-1@127.0.0.1:8089", decode_responses=True)
agent.set("user:1", "Ada Lovelace")
store.execute_command("BRANCH.MERGE", "try-1")
```

The user in the address is the branch that commands work on. Without one it is `main`, or the branch that the token is limited to. With [tokens](#limit-access) on, the token is the password: `redis://try-1:{token}@127.0.0.1:8089`. With [HTTPS](#https) on, this port uses TLS too, and addresses start with `rediss://`.

### Commands that Redis has too

| Command | Notes |
| --- | --- |
| `GET`, `MGET`, `EXISTS` | `MGET` reads all its keys at the same moment. |
| `SET key value [NX \| XX]` | Answered once it is saved to disk, like every write. There are no other options, and keys don't expire. |
| `MSET`, `DEL` | Change all of their keys or none. |
| `MULTI`, `EXEC`, `DISCARD`, `WATCH`, `UNWATCH` | Transactions, with the commands above, and with `KV.GET` and `KV.SCAN` if nothing is written. If any command in one is refused, none of them runs. A watched key that didn't exist, and was made and deleted again, counts as unchanged. |
| `AUTH`, `HELLO`, `PING`, `ECHO`, `SELECT 0`, `RESET`, `QUIT`, `INFO`, `CLIENT`, `COMMAND` | As far as clients need them to connect. |

Any other command or option is an error, never ignored. Keys must be UTF-8 text, and values can hold any bytes. A key can have up to 16 KiB, and a value up to 4 MiB. An update or a transaction can have up to 1,000 keys, and also 4 MiB in total.

### Tortoise's own commands

| Command | Answer |
| --- | --- |
| `KV.GET key` | The value and its version, or null. |
| `KV.SET key value [NX \| XX \| IFVERSION version]` | The new version. Null if the key didn't exist, did, or has another version, and then nothing changes. |
| `KV.DEL key [IFVERSION version]` | 1, or 0 if there was no such key. Null if it has another version. |
| `KV.UPDATE [IFVERSION key version \| IFMISSING key \| IFEXISTS key ...] SET key value \| DEL key ...` | Makes all changes, or none if a condition doesn't hold. `UPDATED` and the new version of each changed key in order, or `REFUSED` and the keys that are in the way with their versions. |
| `KV.SCAN [PREFIX text] [START key] [END key] [LIMIT count]` | The key to pass as `START` for the next page, which is null on the last one, and a list of keys with their values and versions, in key order. |
| `BRANCH.USE name` | `OK`. Commands on this connection now work on that branch. |
| `BRANCH.CREATE name [FROM branch]` | `OK`. Without `FROM`, the new branch is made from the one in use. |
| `BRANCH.LIST` | Each branch and what it was made from. |
| `BRANCH.CHANGES name [START key] [LIMIT count]` | Like `KV.SCAN`, a page of keys that the branch changed, with their values before and after. |
| `BRANCH.MERGE name [ONCONFLICT FAIL \| BRANCH \| PARENT]` | `MERGED` and how many keys changed, or `CONFLICTS`, how many there are, and the first ones: key, value before, in the branch and in its parent. |
| `BRANCH.REFRESH name [ONCONFLICT FAIL \| BRANCH \| PARENT]` | `REFRESHED` and how many changes the branch still has of its own, or conflicts as above. |
| `BRANCH.DROP name` | `OK`. |
| `TOKEN.CREATE branch READ \| WRITE [EXPIRESIN seconds]` | The token and what it allows. |
| `TOKEN.LIST`, `TOKEN.REVOKE id` | The tokens without their secrets, and 1, or 0 if there is no such token. |
| `BACKUP.CREATE`, `BACKUP.LIST` | The new backup once it is complete, and the names of all. |

All of these mean the same as over HTTP, which the other sections describe, including who may do what. A merge with conflicts and a refused update are answers and not errors, so check the first word.

`KV.UPDATE` does in one step what `WATCH` needs several for, and doesn't depend on the connection.

### Errors

Errors start with a word that programs can check:

| Error | Meaning |
| --- | --- |
| `ERR` | The command can't work as it was sent. |
| `NOAUTH`, `WRONGPASS`, `NOPERM` | There is no valid token, the one sent isn't valid, or it doesn't allow that. |
| `NOBRANCH`, `BRANCHEXISTS`, `NOPARENT` | There is no such branch, there already is one, or the branch it was made from is gone. |
| `EXECABORT` | A command in the transaction was refused, so nothing was changed. |
| `BUSY` | The server has too much to do. Nothing was changed, so try again later. |
| `FAILED` | Something is wrong with the server or its disk. A change may still have been saved. |

## Limit access

Out of the box the server has no access control, and only your own machine can reach it. Set an admin token to require a token for every request except `/health`:

```sh
export TORTOISE_ADMIN_TOKEN=$(openssl rand -hex 32)
cargo run --bin server
```

The admin token allows everything. Use it to make a token for each agent, limited to the agent's branch:

```sh
curl -H "Authorization: Bearer $TORTOISE_ADMIN_TOKEN" -X PUT http://127.0.0.1:8088/branches/try-1
curl -H "Authorization: Bearer $TORTOISE_ADMIN_TOKEN" http://127.0.0.1:8088/tokens \
  -d '{"branch": "try-1", "access": "write", "expires_in": 3600}'
```

```json
{"token": "tortoise_5f0c…", "id": "5f0c…", "branch": "try-1", "access": "write", "created_at": 1798480000, "expires_at": 1798483600}
```

The agent sends its token in the same header. The server only stores a hash, so this is the only time you see it.

- `branch`: the one branch that the token works for, which has to exist, or `*` for all of them.
- `access`: `read`, or `write` for both reading and writing.
- `expires_in`: seconds until the token stops working. Leave it out for a token that works until you revoke it.

| A token for | allows |
| --- | --- |
| One branch, `read` | Reading that branch's keys and its changes. |
| One branch, `write` | Also storing and deleting keys in that branch. Not merging it, since that changes the parent, not refreshing it, since that shows what is in the parent now, and not making or deleting branches. |
| `*`, `read` | Reading every branch, and listing them. |
| `*`, `write` | Everything except managing tokens. |

| Request | Result |
| --- | --- |
| `POST /tokens` | Makes a token. Returns 201. |
| `GET /tokens` | Lists the tokens that work now, without their secrets. |
| `DELETE /tokens/{id}` | Revokes a token. Returns 204. |

These three need the admin token. Once a token is revoked or has expired, a request that is still being sent with it fails too. Deleting a branch also revokes the tokens limited to it. A request without a valid token gets a 401, and one that its token doesn't allow gets a 403.

To replace the admin token, restart the server with a new one. The other tokens keep working, and are kept in `tokens.json` in the data folder.

## Configure it

Settings are environment variables, and all of them are optional.

| Variable | Default | What it does |
| --- | --- | --- |
| `TORTOISE_ADDR` | `127.0.0.1:8088` | Address and port to listen on. |
| `TORTOISE_RESP_ADDR` | `127.0.0.1:8089` | The same for [Redis clients](#use-a-redis-client). Servers on the same machine each need their own. |
| `TORTOISE_DATA_DIR` | `data` | Folder for the data files. Created if it is missing. |
| `TORTOISE_BACKUP_DIR` | not set | Folder for [backups](#back-up-and-restore). Created if it is missing. |
| `TORTOISE_TLS_CERT` | not set | Certificate chain file, in PEM format. Set it together with the key to serve HTTPS. |
| `TORTOISE_TLS_KEY` | not set | Private key file, in PEM format. |
| `TORTOISE_ADMIN_TOKEN` | not set | [Requires tokens](#limit-access), and is the one that allows everything. At least 20 characters. |
| `TORTOISE_ALLOW_NO_AUTH` | `0` | Set to `1` to let other machines reach a server without an admin token. |
| `TORTOISE_RECOVER` | `0` | Set to `1` to open a store with a damaged log. See [Damaged files](#damaged-files). |
| `TORTOISE_MAX_REQUESTS` | `1024` | Requests to work on at once, over both protocols together. Any more get a 503 or `BUSY`. |
| `TORTOISE_RECENT_MEMORY_MB` | `256` | Memory for changes that are not in a data file yet, over all branches together. Above it, Tortoise moves some to data files early, so less memory means more and smaller files. Writes only wait at twice as much. The server needs more than this, and for a moment twice as much when it starts. |
| `RUST_LOG` | `warn,server=info` | Log filter. For example, `info` also logs how data files are merged. |

For example:

```sh
TORTOISE_ADDR=127.0.0.1:9000 TORTOISE_DATA_DIR=/tmp/tortoise cargo run --bin server
```

By default only your own machine can reach the server. To listen on another address, such as `0.0.0.0`, set an admin token, or the server won't start. Use HTTPS as well, because anyone who can watch the traffic can otherwise read the tokens. If you trust everyone who can reach the server, set `TORTOISE_ALLOW_NO_AUTH=1` instead.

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
export TORTOISE_ADMIN_TOKEN=$(openssl rand -hex 32)
docker build -t tortoise .
docker run -d --name tortoise --restart unless-stopped -e TORTOISE_ADMIN_TOKEN \
  -p 127.0.0.1:8088:8088 -p 127.0.0.1:8089:8089 -v tortoise-data:/data tortoise
```

The data is in the volume, and the server doesn't run as root. A folder of your own that you mount at `/data` must be writable for user 10001. The image has its own health check, but Docker only reports the result and doesn't restart an unhealthy container. Kubernetes does, with `/health` as the liveness probe.

The `127.0.0.1` after each `-p` keeps the server reachable from your own machine only. Read the note on HTTPS above before you change that. In a container the server always needs an [admin token](#limit-access), because it can't tell who can reach it. Keep the token, as you need it for every request.

### Health and metrics

| Request | Result |
| --- | --- |
| `GET /health` | Returns 200, or 503 if changes can't be saved until the server is restarted. |
| `GET /metrics` | Numbers for [Prometheus](https://prometheus.io), without any keys or branch names. With [tokens](#limit-access) on, it needs one that can read `*`. |

Worth an alert:

- `tortoise_writable` is 0: the log failed, for example because of a broken disk. Restart the server.
- `tortoise_log_write_failures_total` or `tortoise_data_file_failures_total` goes up: often a full disk.
- `tortoise_http_requests_total` with status 503 goes up: more requests at once than `TORTOISE_MAX_REQUESTS`.
- `tortoise_resp_commands_total` with result `BUSY` or `FAILED` goes up: the same for Redis clients.
- `tortoise_http_request_seconds`, `tortoise_resp_command_seconds`, `tortoise_log_write_seconds` and `tortoise_log_rewrite_seconds` show where time goes.

### Overload

Above `TORTOISE_MAX_REQUESTS`, a request gets a 503 with a `Retry-After` header right away and has no effect, so it is safe to send again. `/`, `/health` and `/metrics` are always answered. A client has 30 seconds to send the body of a request, or gets a 408. Up to 10,000 clients can be connected with each protocol, or fewer if the system allows less than 40,000 open files.

A Redis client gets `BUSY` in the same way, and also if the large commands that are arriving at one moment, or the transactions that aren't finished, take up too much memory together. It has 30 seconds to send each command, and 10 seconds to send a token after it connects, or is disconnected. Otherwise a connection can stay open and idle.

### Stopping

On SIGTERM or Ctrl+C the server accepts no new connections, finishes the requests in progress within 8 seconds, and exits. A second signal stops it at once. Either way, and even if it is killed, every change it confirmed is saved.

## Disk space

Deleting keys or overwriting them with much smaller values frees their space in the background, once that is worth rewriting the older files for, which is at about a quarter of their size. Until then the old values stay on disk. They also stay as long as a branch still has them, so delete branches that you no longer need.

## Back up and restore

Set `TORTOISE_BACKUP_DIR`, ideally to a folder on another disk. Then ask the running server for a backup:

```sh
curl -X POST http://127.0.0.1:8088/backups
```

```json
{"name": "20261228T190000.000Z", "branches": 2, "data_files": 3, "bytes": 1048576}
```

| Request | Result |
| --- | --- |
| `POST /backups` | Copies the whole store, with all branches, as it is at that moment. Returns 201 once the copy is complete and has been read back. With [tokens](#limit-access) on, it needs one that can write to `*`. |
| `GET /backups` | Lists the complete backups, oldest first. Needs a token that can read `*`. |

Reads and writes go on during a backup. Each backup is a full copy and takes as much room as the store. The server makes one at a time and never deletes any, so remove old ones yourself. To make them regularly, run the `curl` command from cron or a similar tool. A folder that ends in `.partial` belongs to a backup that is running, or that was interrupted by a crash and can be deleted. Stopping the server cancels a backup that takes longer than the other requests in progress may take, and removes its folder.

A backup is a data folder of its own. To restore one:

1. Stop the server.
2. Check the backup. This reads everything in it, and changes nothing.
   ```sh
   cargo run --bin server check backups/20261228T190000.000Z
   ```
3. Copy it to a new folder, so that the backup stays as it is, and start the server with `TORTOISE_DATA_DIR` set to that folder.

`check` also works on the data folder of a stopped server.

Access tokens are not part of a backup, because restoring them could bring back a token that you have revoked since. To keep the current ones, copy `tokens.json` from the old data folder.

## Damaged files

The log, `wal.log`, and the data files have checksums, so damage is reported and never returned as data.

- **Interrupted write:** after a crash or a power loss, the end of the log can hold a write that was never confirmed. The server drops it and starts normally. If it can't rule out damage to a confirmed write, it logs a warning and keeps a copy of the log as `wal.damaged.1`.
- **Damaged log:** if anything before the last write is damaged, the server doesn't start, because confirmed changes are missing. [Restore a backup](#back-up-and-restore) if you have one. Otherwise start the server once with `TORTOISE_RECOVER=1`. It skips the damaged parts, logs what it skipped, and keeps the original log as `wal.damaged.1` and data files that it can't place as `sst/N.sst.unused`. The state at the start of the log is stored in parts too, so damage there usually costs only the changes in that part. If the part with the list of data files or with the `main` branch is damaged, or a data file is missing, only a backup helps.
- **Damaged data file:** the server doesn't start if it can't open a file. If only some records in it are damaged, reading those returns a 500.

## Upgrade from an earlier version

Earlier versions always used HTTPS on `0.0.0.0:8088`, with `key.pem` and `cert.pem`, and stored data in the folder the server was started from. To keep that setup:

```sh
TORTOISE_ADDR=0.0.0.0:8088 TORTOISE_DATA_DIR=. TORTOISE_ALLOW_NO_AUTH=1 \
  TORTOISE_TLS_CERT=cert.pem TORTOISE_TLS_KEY=key.pem cargo run --bin server
```

The first start converts existing data files to a new format and then removes the old ones. Data files and the log, `wal.log`, both change, and the log now records which files belong to which branch, so never delete it. Earlier versions can't read either, so back up the data folder first if you may want to go back.

If you start an earlier version on the data folder by mistake, it refuses to run, but some versions change the log first and keep the original as `wal.damaged.1`. If this version then reports a damaged log, stop the server and move the newest `wal.damaged.N` back to `wal.log`. `TORTOISE_RECOVER=1` would lose changes in this case.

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

`tests/formats` has stores that earlier versions wrote, which every version must be able to read. If you change what is stored, follow [the rules for that](docs/format.md#changing-the-format).

To measure what branches cost, run `cargo bench --bench branches`.
