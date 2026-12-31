# Safe updates

When several agents work on the same keys, one can overwrite what another just wrote. To prevent that, make your change depend on what you have read.

![Two agents read version 1 of a key. The first one to write makes version 2. The second one is refused, because it still expects version 1.](images/versions.svg)

This works the same way on every branch.

## Change a key only if nobody else did

Every write gives a key a new version. `KV.GET` returns it with the value. Send it back with your change:

```sh
tortoise SET stock 3
# OK
tortoise KV.GET stock
# {"value":"3","version":"1a2be031368-1ad5be0d"}
tortoise KV.SET stock 2 IFVERSION 1a2be031368-1ad5be0d
# 1a2be0313a1-90aa41c7
```

The answer is the new version. If somebody had written or deleted the key in the meantime, the answer would be null, and nothing would have changed. In that case, read the key again and decide anew:

```python
import tortoise_client

store = tortoise_client.connect("tortoise://127.0.0.1:8089", text=True)
store.call("SET", "stock", 3)

while True:
    read = store.call("KV.GET", "stock")
    left = int(read["value"]) - 1
    if store.call("KV.SET", "stock", left, "IFVERSION", read["version"]):
        break
print(left)
# 2
```

To make a key only if there is none yet, use `KV.SET key value NX`.

## Change several keys at once

`KV.UPDATE` makes all of its changes or none, even if the server crashes. No other command sees only some of them. This sells a book, if the stock is still what you read and nobody has made this order yet:

```sh
tortoise KV.UPDATE IFVERSION stock 1a2be0313a1-90aa41c7 IFMISSING order:7 SET stock 1 SET order:7 '1 book' DEL cart:7
# {"status":"UPDATED","versions":["1a2be031502-5b1c77d0","1a2be031502-02fd9e13",null]}
```

The conditions come first, and can be about keys that you only read. If one doesn't hold, nothing changes. The status is then `REFUSED`, and the answer has the keys that are in the way, with their current versions.

An update can have up to 1,000 changes. For more than that, make the changes in [a branch](branches.md) and merge it, which is also all or nothing.

If you need no conditions, you can also send [several commands together](commands.md#several-commands-together).

## If you get no answer

If the connection breaks, or you get a `FAILED` error, the change may still have been saved. Read the keys to find out. With `IFVERSION`, sending it again does no harm: if the first attempt worked, the second is refused. [All other errors](errors.md#is-it-safe-to-send-again) tell you that nothing was changed.
