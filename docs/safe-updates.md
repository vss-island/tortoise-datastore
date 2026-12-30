# Safe updates

When several agents work on the same keys, one can overwrite what another just wrote. These commands prevent that. They work the same way on every branch.

## Change a key only if nobody else did

Every write gives a key a new version. `KV.GET` returns it with the value, and `KV.SET` returns the new one. Send back the version that you read:

```sh
tortoise KV.GET user:1
tortoise KV.SET user:1 'Ada Lovelace' IFVERSION 1a2be031368-3df5cf7e
```

If the key was written or deleted in the meantime, nothing changes and the answer is null. Read the key again and decide what to do.

## Change several keys at once

`KV.UPDATE` makes all of its changes or none, even if the server crashes. No other command sees only some of them.

```sh
tortoise KV.UPDATE IFVERSION stock 1a2be031368-1ad5be0d IFMISSING order:7 \
  SET stock 2 SET order:7 '1 book' DEL cart:7
```

The conditions come first, and can be about keys that you only read. If one doesn't hold, nothing changes, the status is `REFUSED`, and the answer has the current versions of the keys that are in the way. Each key can be in one condition and one change.

An update can have up to 1,000 changes and 1,000 conditions. For more than that, make the changes in a branch and merge it, which is also all or nothing.

Without conditions, [any commands for keys and vectors](commands.md#several-commands-together) can take effect together.

If you get no answer or a `FAILED` error, the change may still have been saved, and sending it again can then be refused. Read the keys to find out. All other errors tell you that [nothing was changed](commands.md#errors).
