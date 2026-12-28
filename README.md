# Tortoise data store

A small key-value store with an HTTP API, built on a log-structured merge tree.

## Run it

You need [Rust](https://rustup.rs) 1.89 or newer and the OpenSSL development files:

- Debian or Ubuntu: `sudo apt install build-essential pkg-config libssl-dev`
- macOS: `brew install openssl@3 pkg-config`

Then, from a clone of this repository:

```sh
cargo run --bin server
```

The server listens on `http://127.0.0.1:8088` and creates a `data` folder for its files. Stop it with Ctrl+C.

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

## Configure it

Settings are environment variables, and all of them are optional.

| Variable | Default | What it does |
| --- | --- | --- |
| `TORTOISE_ADDR` | `127.0.0.1:8088` | Address and port to listen on. |
| `TORTOISE_DATA_DIR` | `data` | Folder for the data files. Created if it is missing. |
| `TORTOISE_TLS_CERT` | not set | Certificate chain file, in PEM format. Set it together with the key to serve HTTPS. |
| `TORTOISE_TLS_KEY` | not set | Private key file, in PEM format. |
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

## Upgrade from an earlier version

Earlier versions always used HTTPS on `0.0.0.0:8088`, with `key.pem` and `cert.pem`, and stored data in the folder the server was started from. To keep that setup:

```sh
TORTOISE_ADDR=0.0.0.0:8088 TORTOISE_DATA_DIR=. \
  TORTOISE_TLS_CERT=cert.pem TORTOISE_TLS_KEY=key.pem cargo run --bin server
```

The first start converts existing data files to a new format and then removes the old ones. Earlier versions can't read the new files, so back up the data folder first if you may want to go back.

## Test it

```sh
cargo test
```
