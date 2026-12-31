# Connect

You can talk to Tortoise from the [command line](#from-the-command-line), from [Python](#from-python), or from [any other language](#from-other-languages).

## Addresses

An address names a server and, if you like, a branch:

| Address | Works on |
| --- | --- |
| `tortoise://127.0.0.1:8089` | The branch `main`, or the one that your token is limited to |
| `tortoise://127.0.0.1:8089/try-1` | The branch `try-1` |
| `tortoises://db.example/try-1` | The same, for a server with [TLS](operations.md#tls) |

A [token](access.md) is never part of the address, because addresses end up in logs. You pass it separately.

## From the command line

Install the tool from a clone of the repository with `cargo install --path . --bin tortoise`. It sends one command, and prints a value as it is and any other answer as JSON:

```sh
tortoise SET user:1 Ada
tortoise -b try-1 GET user:1
tortoise -x SET report < report.pdf
```

| Option | Or set | Meaning |
| --- | --- | --- |
| `-u`, `--url` | `TORTOISE_URL` | The address. `tortoise://127.0.0.1:8089` if you leave it out. |
| `-b`, `--branch` | | The branch, instead of the one in the address |
| `-x`, `--stdin` | | Take the last argument from the standard input |
| | `TORTOISE_TOKEN` | The token, if the server needs one |
| | `TORTOISE_CA` | A file with a certificate authority to trust |

If a command is refused, the tool prints the [error](errors.md) and exits with a failure.

## From Python

[The client](../clients/python/tortoise_client.py) is one file without dependencies, for Python 3.9 or newer. Copy it next to your program.

```python
import tortoise_client

store = tortoise_client.connect("tortoise://127.0.0.1:8089", text=True)
store.call("SET", "user:1", "Ada")
print(store.call("KV.GET", "user:1"))
# {'value': 'Ada', 'version': '1a2be031368-3df5cf7e'}
```

`call` takes the name of a [command](commands.md) and its arguments. Answers with named fields are dicts.

`connect` also takes:

| Argument | Meaning |
| --- | --- |
| `token` | The token, if the server needs one |
| `text=True` | Return values as text. Without it, they are bytes. |
| `timeout` | How many seconds to wait for the server. Without it, forever. |
| `ca` | A file with a certificate authority to trust |

### Work on a branch

```python
store.call("BRANCH.CREATE", "try-1")
agent = store.branch("try-1")
agent.call("SET", "user:1", "Ada Lovelace")
```

`branch` uses the same connection and doesn't make the branch. You can also put the branch into the address.

### Handle errors

```python
from tortoise_client import TortoiseError

try:
    store.branch("gone").call("GET", "user:1")
except TortoiseError as error:
    print(error.code, error.unchanged)
# NOBRANCH True
```

`unchanged` is true if the command surely had no effect, so that you can send it again. [Errors and limits](errors.md) lists the codes.

### Send many commands

`call_many` doesn't wait for one answer before it sends the next command, which is much faster:

```python
answers = store.call_many(["SET", f"item:{i}", "new"] for i in range(1000))
refused = [answer for answer in answers if isinstance(answer, TortoiseError)]
print(len(refused))
# 0
```

The commands can take effect in any order. One that is refused doesn't raise an exception, but its answer is the error.

### Change several things at once

`transact` sends commands that take effect together, or not at all:

```python
answers = store.transact(["SET", "ticket:1:owner", "Ada"], ["DEL", "queue:1"], ["GET", "user:1"])
print(answers)
# ['OK', 0, 'Ada']
```

[Several commands together](commands.md#several-commands-together) says which commands you can use.

### Threads

Several threads can share a connection, but they wait for each other. Give a thread that [waits for changes](watching.md) a connection of its own.

## From other languages

Clients for Redis work with Tortoise, in any language. [Use a Redis client](redis.md) shows how, and what to watch out for.

Tortoise's [own protocol](protocol.md) is small. A client for it takes about 200 lines, and the one for Python is a good example. There is also one for [Rust](../src/client.rs) in the repository.
