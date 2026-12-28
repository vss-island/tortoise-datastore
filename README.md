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

Store an event for the probe `probe-1`:

```sh
curl -X PUT http://127.0.0.1:8088/probe/probe-1/event/event-1 \
  -H 'Content-Type: application/json' \
  -d '{
    "probeId": "probe-1",
    "eventId": "event-1",
    "messageType": "spaceCartography",
    "eventTransmissionTime": 1640995200000,
    "messageData": [{
      "measureName": "Spherical coordinate system - euclidean distance",
      "measureCode": "SCSED",
      "measureUnit": "parsecs",
      "measureValue": "5399e5",
      "measureValueDescription": "Euclidean distance from earth",
      "measureType": "Positioning",
      "componentReading": "43e23"
    }]
  }'
```

Read the latest event for that probe:

```sh
curl http://127.0.0.1:8088/probe/probe-1/latest
```

"Latest" means the highest `eventTransmissionTime`. An event with a lower one than the stored event is ignored. `measureCode` must be one of `SCSED`, `SCSEAA`, `SCSEPA`, `LER`, `PLSE` or `PDL`.

## Configure it

Settings are environment variables, and all of them are optional.

| Variable | Default | What it does |
| --- | --- | --- |
| `TORTOISE_ADDR` | `127.0.0.1:8088` | Address and port to listen on. |
| `TORTOISE_DATA_DIR` | `data` | Folder for the data files. Created if it is missing. |
| `TORTOISE_TLS_CERT` | not set | Certificate chain file, in PEM format. Set it together with the key to serve HTTPS. |
| `TORTOISE_TLS_KEY` | not set | Private key file, in PEM format. |
| `RUST_LOG` | `warn,server=info` | Log filter. For example, `info` also logs every payload that is written. |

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
