# Settle conflicts

If a branch and its parent set the same key to different values, that is a conflict. A merge or a refresh then changes nothing, and tells you about it:

```sh
tortoise SET ticket:1 '{"title":"Login fails","priority":null,"owner":null}'
# OK
tortoise BRANCH.CREATE try-1
# OK
tortoise -b try-1 SET ticket:1 '{"title":"Login fails","priority":"high","owner":null}'
# OK
tortoise SET ticket:1 '{"title":"Login fails","priority":null,"owner":"Ada"}'
# OK
tortoise BRANCH.MERGE try-1
# {
#   "status": "CONFLICTS",
#   "count": 1,
#   "conflicts": [
#     {
#       "key": "ticket:1",
#       "before": "{\"title\":\"Login fails\",\"priority\":null,\"owner\":null}",
#       "branch": "{\"title\":\"Login fails\",\"priority\":\"high\",\"owner\":null}",
#       "parent": "{\"title\":\"Login fails\",\"priority\":null,\"owner\":\"Ada\"}",
#       "version": "1a2c9e5f9d9-de3e1b56"
#     }
#   ]
# }
```

`before` is the value that both started from, and `version` is the one in the parent.

## Which way to use

| If | Use |
| --- | --- |
| The values are JSON objects, and their fields don't depend on each other | [`FIELDS`](#combine-fields) |
| One side is always right | [`ONCONFLICT`](#pick-a-side) |
| Somebody decides for each key | [`RESOLVE`](#resolve-keys-one-by-one) |
| Values depend on several keys, such as counts | [A refresh, and `IFCURRENT`](#merge-only-what-you-checked) |
| Several branches each solve the whole problem | [Only merge the best one](#replace-dont-mix) |

All of these work for a merge and for a refresh, except `IFCURRENT`, which is only for a merge. For vectors, use `ONCONFLICT`.

## Combine fields

![The branch sets the priority and the parent sets the owner. With FIELDS, the result has both.](images/fields.svg)

With `FIELDS`, JSON objects are combined field by field, also objects inside of them:

```sh
tortoise BRANCH.MERGE try-1 FIELDS PREVIEW
# {
#   "status": "PREVIEW",
#   "next": null,
#   "changes": [
#     {
#       "key": "ticket:1",
#       "before": "{\"title\":\"Login fails\",\"priority\":null,\"owner\":\"Ada\"}",
#       "after": "{\"title\":\"Login fails\",\"priority\":\"high\",\"owner\":\"Ada\"}"
#     }
#   ]
# }
```

Only a field that both sides set to different values is still a conflict, and so is a list that both changed.

> [!WARNING]
> Leave `FIELDS` out if the fields of a value depend on each other. If a closed ticket must not have an owner, for example, combining "closed" from one side with "owner" from the other breaks that rule.

## Pick a side

`ONCONFLICT BRANCH` or `ONCONFLICT PARENT` uses the value of that side for all conflicts:

```sh
tortoise BRANCH.REFRESH try-1 FIELDS ONCONFLICT PARENT
# {"status":"REFRESHED","count":1}
```

Together with `FIELDS`, it only picks the fields that are in conflict. It picks the whole value if the two can't be combined. That is so if one of the values isn't a JSON object, if an object has the same field twice, or if the result would be longer than 4 MiB.

## Resolve keys one by one

`RESOLVE key version BRANCH` uses the branch's value for that key, and `RESOLVE key version PARENT` the parent's. It is always the whole value. Pass the version that the conflict shows, or `MISSING` if that is null.

If somebody has changed the parent's value since, the key is a conflict again, whatever the other options say. So you never overwrite what you haven't seen.

To write a combined value yourself, first store it in the branch, and then choose the branch:

```sh
tortoise SET user:1 'Ada King'
# OK
tortoise -b try-1 SET user:1 'Ada Lovelace'
# OK
tortoise KV.GET user:1
# {"value":"Ada King","version":"1a2be031368-3df5cf7e"}
tortoise -b try-1 SET user:1 'Ada King, Countess of Lovelace'
# OK
tortoise BRANCH.MERGE try-1 RESOLVE user:1 1a2be031368-3df5cf7e BRANCH
# {"status":"MERGED","count":2}
```

`RESOLVE` with `PARENT` can also leave out a change of the branch that isn't in conflict. One merge can resolve up to 1,000 keys.

## Merge only what you checked

Some mistakes are in no single key. If two branches each lower a count from 5 to 4, both wrote the same value. That is no conflict, and yet the merged count is wrong.

For such data, refresh the branch, work out again what depends on several keys, and merge with `IFCURRENT`. If anything in the parent has changed since the refresh, nothing is merged and the status is `OUTDATED`. Then start over:

```python
# `store` works on the parent and `agent` on the branch. `count_again` is yours.
while True:
    store.call("BRANCH.REFRESH", "try-1", "FIELDS", "ONCONFLICT", "PARENT")
    count_again(agent)
    if store.call("BRANCH.MERGE", "try-1", "IFCURRENT")["status"] == "MERGED":
        break
```

## Replace, don't mix

A merge only brings over what the branch changed. Suppose that several branches each hold a complete solution to the same problem. If you merge one and then a second one, the second keeps what the first changed in all other keys, even with `ONCONFLICT BRANCH`. The mix of both can be wrong.

So compare the branches, and merge only the best one, with `IFCURRENT`. If another one is in the parent already, refresh your branch, store the whole solution in it again, and then merge with `IFCURRENT`.

> [!NOTE]
> For the exact 3-way `MergePlan` algorithm, duplicate-key handling, `MAX_DEPTH = 32` JSON recursion, and offloaded large-merge rechecking, see [Architecture: Branching & 3-way merge](architecture-branching.md).
