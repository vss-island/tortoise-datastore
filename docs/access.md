# Limit access

## Require a token

Out of the box the server has no access control, and only your own machine can reach it. Set an admin token to require a token from every client:

```sh
export TORTOISE_ADMIN_TOKEN=$(openssl rand -hex 32)
cargo run --release --bin server
```

The admin token allows everything, so keep it to yourself.

## Give an agent a token

Use the admin token to make a branch for the agent, and a token that only works there:

```sh
export TORTOISE_TOKEN=$TORTOISE_ADMIN_TOKEN
tortoise BRANCH.CREATE try-1
tortoise TOKEN.CREATE try-1 WRITE EXPIRESIN 3600
```

The answer has the token, which starts with `tortoise_`, its id, and what it allows. The server only stores a hash, so this is the only time that you see the token.

The agent then connects with it, and works on its branch without having to name it:

```python
store = tortoise_client.connect("tortoise://127.0.0.1:8089", token="tortoise_...")
```

For the command line tool, put the token into `TORTOISE_TOKEN`. A token is not part of the address, because addresses end up in logs.

## What a token allows

A token is for one branch, or for all of them if you pass `*`. It allows reading with `READ`, and also writing with `WRITE`. With `EXPIRESIN`, it stops working after that many seconds.

| A token for | allows |
| --- | --- |
| One branch, `READ` | Reading that branch's keys and its changes. |
| One branch, `WRITE` | Also storing and deleting keys in that branch. |
| `*`, `READ` | Reading every branch, listing them, and previews of merges. |
| `*`, `WRITE` | Everything except managing tokens. |

A token for one branch doesn't allow merging it, because that changes the parent, or refreshing it, because that shows what is in the parent now. It also can't make or drop branches, or change when they expire. Those are for whoever reviews the work.

## Revoke a token

`TOKEN.CREATE`, `TOKEN.LIST` and `TOKEN.REVOKE` need the admin token. Once a token is revoked or has expired, connections that use it are refused at their next command, even if that is still being sent, and idle ones are closed within 30 seconds. Dropping a branch also revokes the tokens limited to it.

## Replace the admin token

To replace the admin token, restart the server with a new one. The other tokens keep working, and are kept in `tokens.json` in the data folder.
