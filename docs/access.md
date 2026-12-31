# Limit access

Out of the box the server has no access control, and only your own machine can reach it. Set an admin token to require a token from every client:

```sh
export TORTOISE_ADMIN_TOKEN=$(openssl rand -hex 32)
cargo run --release --bin server
```

The admin token allows everything. Use it to make a token for each agent, limited to the agent's branch:

```sh
export TORTOISE_TOKEN=$TORTOISE_ADMIN_TOKEN
tortoise BRANCH.CREATE try-1
tortoise TOKEN.CREATE try-1 WRITE EXPIRESIN 3600
```

The answer has the token, which starts with `tortoise_`, its id, and what it allows. The agent then connects with it, and works on its branch without having to name it. For `tortoise`, put the token into `TORTOISE_TOKEN`, and in Python pass it to `connect`. A token is not part of the address, because addresses end up in logs. The server only stores a hash, so this is the only time you see the token.

## What a token allows

`TOKEN.CREATE branch READ | WRITE [EXPIRESIN seconds]` takes:

- The one branch that the token works for, which has to exist, or `*` for all of them.
- `READ`, or `WRITE` for both reading and writing.
- The seconds until the token stops working. Leave them out for a token that works until you revoke it.

| A token for | allows |
| --- | --- |
| One branch, `READ` | Reading that branch's keys and its changes. |
| One branch, `WRITE` | Also storing and deleting keys in that branch. Not merging it, since that changes the parent, not refreshing it, since that shows what is in the parent now, and not making or deleting branches, or changing when they expire. |
| `*`, `READ` | Reading every branch, listing them, and previews of merges. |
| `*`, `WRITE` | Everything except managing tokens. |

## Revoke a token

`TOKEN.CREATE`, `TOKEN.LIST` and `TOKEN.REVOKE` need the admin token. Once a token is revoked or has expired, connections that use it are refused at their next command, even if that is still being sent, and idle ones are closed within 30 seconds. Dropping a branch also revokes the tokens limited to it.

## Replace the admin token

To replace the admin token, restart the server with a new one. The other tokens keep working, and are kept in `tokens.json` in the data folder.
