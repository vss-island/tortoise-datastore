# Run a server

[Quickstart](quickstart.md) starts a server for you alone. This page is about one that others depend on.

## Before others use it

1. Set an [admin token](access.md), and give each agent a token of its own.
2. Use [TLS](#tls) if anyone but your own machine can reach it.
3. Set `TORTOISE_BACKUP_DIR`, and [make backups](backups.md) regularly.
4. Watch [the metrics](monitoring.md).
5. Let branches [expire](branches.md#let-branches-expire), so that forgotten ones don't fill the disk.
6. If you can't wait for a restore when a machine fails, keep [a live copy](live-copy.md).

All settings are environment variables. [Settings](settings.md) lists them.

## In a container

```sh
export TORTOISE_ADMIN_TOKEN=$(openssl rand -hex 32)
docker build -t tortoise .
docker run -d --name tortoise --restart unless-stopped -e TORTOISE_ADMIN_TOKEN \
  -p 127.0.0.1:8088:8088 -p 127.0.0.1:8089:8089 -v tortoise-data:/data tortoise
```

The data is in the volume, and the server doesn't run as root. A folder of your own that you mount at `/data` must be writable for user 10001. The image has its own health check, but Docker only reports the result and doesn't restart an unhealthy container. Kubernetes does, with `/health` as the liveness probe.

The `127.0.0.1` after each `-p` keeps the server reachable from your own machine only. Read [the note on other addresses](#listen-on-other-addresses) before you change that. In a container the server always needs an [admin token](access.md), because it can't tell who can reach it. Keep the token, as you need it for every connection.

The image also has [the command line tool](connect.md#from-the-command-line):

```sh
docker exec -e TORTOISE_TOKEN=$TORTOISE_ADMIN_TOKEN tortoise tortoise SET user:1 Ada
```

## Listen on other addresses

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

## Stopping

On SIGTERM or Ctrl+C the server accepts no new connections, finishes the commands in progress within 8 seconds, and exits. A second signal stops it at once. Either way, and even if it is killed, every change it confirmed is saved.
