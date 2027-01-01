# Hear about changes

An agent that works with others can wait for them. It doesn't have to read the same keys again and again.

## Wait for a change

[`KV.CHANGES`](commands-keys.md#kvchanges) returns a position. Send it back later, and you get the keys that were set or deleted since, and a new position:

```sh
tortoise KV.CHANGES
# {"position":"b1034016e8e3e165-0","keys":[]}
tortoise SET ticket:1 open
# OK
tortoise KV.CHANGES SINCE b1034016e8e3e165-0 WAIT 60000
# {"position":"b1034016e8e3e165-1","keys":["ticket:1"]}
```

With `WAIT`, the server answers as soon as there is a change. If none comes within that many milliseconds, the list is empty. You can wait for up to an hour.

## Follow keys without missing anything

First get a position, and then read. That way you miss nothing, even if the connection breaks in between:

```python
import tortoise_client
from tortoise_client import TortoiseError

# Must wait for longer than WAIT below.
store = tortoise_client.connect("tortoise://127.0.0.1:8089", text=True, timeout=90)

def follow(prefix):
    """Yields what each key with this prefix is now, and again whenever that changes."""
    position = None
    while True:
        if position is None:
            position = store.call("KV.CHANGES")["position"]
            start = ""
            while start is not None:
                page = store.call("KV.SCAN", "PREFIX", prefix, "START", start)
                yield from ((item["key"], item["value"]) for item in page["items"])
                start = page["next"]
        try:
            news = store.call("KV.CHANGES", "SINCE", position, "PREFIX", prefix, "WAIT", 60_000)
        except TortoiseError as error:
            if error.code != "OLDPOSITION":
                raise
            position = None
            continue
        position = news["position"]
        if news["keys"]:
            yield from zip(news["keys"], store.call("MGET", *news["keys"]))
```

While the Python client waits, other threads can't use the same connection. So give it one of its own, as above.

## What you hear about

- A key that changed several times is listed once.
- You can hear about a change that you have already seen.
- Merging a branch counts as changing the keys in its parent.
- A vector is listed as its set and its element, but not if you ask for a `PREFIX`.
- With `LIMIT`, the position is that of the last key in the answer, so you can go on from there.

## When a position is too old

The server keeps the latest changes in memory, up to 16 MB for all branches together, starting with the first `KV.CHANGES`. If it can't tell what changed, it answers with the error `OLDPOSITION`. Then get a new position and read again, like the code above. This happens:

- after a restart, or on another server
- if there were too many changes since
- if the branch was made or refreshed since

A command that waits doesn't count towards [the limit for requests](monitoring.md#overload).

> [!NOTE]
> See [Architecture: Protocols, auth & change watching](architecture-protocol.md#change-watching-srcdatastorechange_logrs) for how prefix-indexed `Waiters` and zero-miss writer ordering work internally.
