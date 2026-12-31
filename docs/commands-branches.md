# Commands for branches

[Branches](branches.md) explains how to work with them, and [Settle conflicts](conflicts.md) what to do if both sides changed the same key.

`CONFLICTS`, `OUTDATED` and `PREVIEW` are answers and not errors, so no client raises an exception for them. Check the `status`.

The examples build on each other.

## BRANCH.CREATE

```text
BRANCH.CREATE name [FROM branch] [EXPIRESIN seconds]
```

Makes a branch. It takes the same short time however much data there is.

| Option | Meaning |
| --- | --- |
| `FROM branch` | Which branch to make it from. Without it, from the one that the command works on, which is usually `main`. |
| `EXPIRESIN seconds` | Drop the branch after this time |

A name has up to 100 letters, digits, dots, dashes and underscores. It can't start with a dot, and can't be `default`.

**Answer:** `OK`, or the error `BRANCHEXISTS`.

```sh
tortoise SET user:1 Ada
# OK
tortoise BRANCH.CREATE try-1 EXPIRESIN 86400
# OK
```

## BRANCH.LIST

```text
BRANCH.LIST
```

**Answer:** all branches, each with its `name`, its `parent`, which it was made from, and `expires_at`, in seconds since 1970, or null.

```sh
tortoise BRANCH.LIST
# [
#   {"name":"main","parent":null,"expires_at":null},
#   {"name":"try-1","parent":"main","expires_at":1798770021}
# ]
```

## BRANCH.CHANGES

```text
BRANCH.CHANGES name [START key] [LIMIT count]
```

Shows what the branch changed.

**Answer:** [a page](commands.md#pages) of `changes`, each with its `key`, and its value `before` and `after`. Null stands for a key that doesn't exist.

```sh
tortoise -b try-1 SET user:1 'Ada Lovelace'
# OK
tortoise BRANCH.CHANGES try-1
# {"next":null,"changes":[{"key":"user:1","before":"Ada","after":"Ada Lovelace"}]}
```

## BRANCH.MERGE

```text
BRANCH.MERGE name [IFCURRENT] [FIELDS] [ONCONFLICT FAIL | BRANCH | PARENT]
             [RESOLVE key version BRANCH | PARENT ...]
             [PREVIEW [START key] [LIMIT count]]
```

Makes the branch's changes in its parent, all at once. The branch stays.

| Option | Meaning |
| --- | --- |
| `PREVIEW` | Change nothing, and show what the merge would do. `START` and `LIMIT` are for [its pages](commands.md#pages). |
| `FIELDS` | [Combine](conflicts.md#combine-fields) JSON objects field by field |
| `ONCONFLICT FAIL` | Change nothing if there is a conflict. This is the default. |
| `ONCONFLICT BRANCH`, `ONCONFLICT PARENT` | Use the value of [that side](conflicts.md#pick-a-side) for all conflicts |
| `RESOLVE key version BRANCH`, or `PARENT` | [Pick a side for one key](conflicts.md#resolve-keys-one-by-one), if the parent's value still has this version. Up to 1,000 times. |
| `IFCURRENT` | [Merge only](conflicts.md#merge-only-what-you-checked) if the parent hasn't changed since the branch was made or refreshed |

**Answer:** a `status`, and more depending on it:

| `status` | Meaning | Also has |
| --- | --- | --- |
| `MERGED` | It is done | `count`: how many keys changed in the parent |
| `CONFLICTS` | Both sides changed the same keys. Nothing was merged. | `count`: how many conflicts, and `conflicts`: the first 1,000 of them, or 4 MiB |
| `OUTDATED` | `IFCURRENT` didn't hold. Nothing was merged. | |
| `PREVIEW` | Nothing was merged | [A page](commands.md#pages) of `changes`: each with its `key`, the value in the parent now as `before`, and after the merge as `after` |

Each conflict has its `key`, the value `before` the two sides changed it, the values in the `branch` and in its `parent`, and the `version` in the parent.

```sh
tortoise BRANCH.MERGE try-1 PREVIEW
# {"status":"PREVIEW","next":null,"changes":[{"key":"user:1","before":"Ada","after":"Ada Lovelace"}]}
tortoise SET user:1 'Ada King'
# OK
tortoise BRANCH.MERGE try-1
# {
#   "status": "CONFLICTS",
#   "count": 1,
#   "conflicts": [
#     {
#       "key": "user:1",
#       "before": "Ada",
#       "branch": "Ada Lovelace",
#       "parent": "Ada King",
#       "version": "1a2c9e5f9d9-de3e1b56"
#     }
#   ]
# }
tortoise BRANCH.MERGE try-1 RESOLVE user:1 1a2c9e5f9d9-de3e1b56 BRANCH
# {"status":"MERGED","count":1}
```

## BRANCH.REFRESH

```text
BRANCH.REFRESH name [FIELDS] [ONCONFLICT FAIL | BRANCH | PARENT]
               [RESOLVE key version BRANCH | PARENT ...]
               [PREVIEW [START key] [LIMIT count]]
```

Takes in what has changed in the parent. The branch keeps its own changes, and the parent stays as it is. The options are those of [`BRANCH.MERGE`](#branchmerge). In a preview, the values are those of the branch.

**Answer:** the `status` is `REFRESHED`, with the `count` of changes that the branch still has of its own, or `CONFLICTS` or `PREVIEW` as for a merge.

```sh
tortoise SET user:2 Grace
# OK
tortoise BRANCH.REFRESH try-1
# {"status":"REFRESHED","count":0}
tortoise -b try-1 GET user:2
# Grace
```

## BRANCH.EXPIRE

```text
BRANCH.EXPIRE name seconds | NEVER
```

Drops the branch that many seconds from now, or no longer drops it by itself.

**Answer:** `OK`.

```sh
tortoise BRANCH.EXPIRE try-1 NEVER
# OK
```

## BRANCH.DROP

```text
BRANCH.DROP name
```

Deletes the branch with its unmerged changes, and revokes [the tokens](access.md) that are limited to it.

**Answer:** `OK`, or the error `NOBRANCH`.

```sh
tortoise BRANCH.DROP try-1
# OK
```
