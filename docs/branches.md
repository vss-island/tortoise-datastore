# Branches

New to branches? Start with the [walkthrough](walkthrough.md).

A branch starts out equal to the branch it is made from, and later changes on either side don't show up on the other. Making one takes the same short time however much data there is, because it copies nothing.

```sh
redis-cli -p 8089 BRANCH.CREATE try-1
redis-cli -u redis://try-1:x@127.0.0.1:8089 SET user:1 'Ada Lovelace'
redis-cli -p 8089 BRANCH.CHANGES try-1
redis-cli -p 8089 BRANCH.MERGE try-1
redis-cli -p 8089 BRANCH.DROP try-1
```

The `x` stands for a password. Without one, `redis-cli` and some other clients [write to `main` instead](commands.md#connect).

- `BRANCH.MERGE` makes the branch's changes in the branch it was made from, all at once.
- `BRANCH.REFRESH` takes in what has changed since in the branch it was made from. The branch keeps its own changes.
- `BRANCH.DROP` deletes the branch and its unmerged changes.

## Keep an agent in its branch

To keep an agent away from `main`, give it `redis://try-1:x@127.0.0.1:8089` as the address of its store, [with a password](commands.md#connect) as here. On its own this prevents mistakes, not attacks, because the agent can switch to another branch. To enforce it, also give the agent [a token for that branch](access.md).

## Let branches expire

Agents can crash or forget to clean up, and each branch that they leave behind keeps [old data on disk](operations.md#disk-space). So give a branch a time to live, such as a day:

```sh
redis-cli -p 8089 BRANCH.CREATE try-2 EXPIRESIN 86400
redis-cli -p 8089 BRANCH.EXPIRE try-2 86400
```

The second command gives it another day from now. Using or merging the branch doesn't. Once the time is over, the server drops the branch within a few seconds, with its unmerged changes and [its tokens](access.md), just like `BRANCH.DROP`. That goes by the clock of the server, and if the server was stopped at that time, by when it starts again. This is also true for a [backup](recovery.md#back-up-and-restore) that you start later.

## Look before you merge

`BRANCH.CHANGES` shows what the branch did. To see what a merge would do to the parent, which others may have changed too, add `PREVIEW` to the command with all its other options:

```sh
redis-cli -p 8089 BRANCH.MERGE try-1 FIELDS PREVIEW
```

The answer has `PREVIEW`, the key that the next page starts with, or null, and for each key that would change, the value in the parent now and the one after the merge. If the merge would be refused, the answer is the same as that of the merge. To see the rest despite conflicts, add `ONCONFLICT PARENT`. With `BRANCH.REFRESH`, the values are those of the branch.

Previews and `BRANCH.CHANGES` take time in proportion to what the branch changed, about a second for 300,000 keys. As many run at once as there are cores, and others wait. If too many wait, they get a `BUSY` error. They stop if their client closes the connection.

Both sides can change after the preview, and pages are not all from the same moment. To merge just what you saw, let nobody write to the branch, and use `IFCURRENT` for all pages of the preview and for the merge.

## When both sides changed

If both sides set a key to different values, a merge or a refresh changes nothing. It answers `CONFLICTS`, how many there are, and up to 1,000 of them or 4 MiB, each with the key, its value before, in the branch, and in its parent, and the version in the parent.

### Combine fields

With `FIELDS`, values that are JSON objects are combined, also objects inside of them. If one agent set the priority of a ticket and another its assignee, the result has both. Only a field that both sides set to different values is still a conflict, and so is a list that both changed. Leave the option out if the fields of a value depend on each other.

```sh
redis-cli -p 8089 BRANCH.MERGE try-1 FIELDS
```

### Pick a side

`ONCONFLICT BRANCH` or `ONCONFLICT PARENT` picks one for all conflicts. With `FIELDS`, it picks only the fields in conflict, but still the whole value if the two can't be combined: if one of them or the value before isn't a JSON object, has the same field twice, or if the result would be longer than 4 MiB. A refresh is a good time to do that for a branch that is in use for long, because it changes nothing in the parent, and you can check the result before you merge.

### Resolve keys one by one

`RESOLVE key version BRANCH` uses the value of the branch for that key, and `RESOLVE key version PARENT` that of the parent, always the whole value. To combine them yourself, first store the result in the branch. The version is the last item of the conflict, or `MISSING` if it is null. If the parent's value was changed since, the key is a conflict again, whatever the other options say, so you never overwrite what you haven't seen:

```sh
redis-cli -u redis://try-1:x@127.0.0.1:8089 SET user:1 'Ada King, Countess of Lovelace'
redis-cli -p 8089 BRANCH.MERGE try-1 RESOLVE user:1 1a2be031368-3df5cf7e BRANCH
```

With `PARENT`, this also leaves out a change of the branch that is no conflict. A merge can resolve up to 1,000 keys. For vectors, use `ONCONFLICT`. `FIELDS` makes no difference for them.

### Merge only what you checked

Some mistakes are in no single key. If two branches each lower a count from 5 to 4, both wrote the same value, so that is not a conflict, and the merged count is wrong. For such data, refresh the branch, work out values that depend on several keys again, and merge with `IFCURRENT`. If anything in the parent changed since the refresh, nothing is merged and the answer is `OUTDATED`. Then start over with the refresh:

```python
# `store` works on the parent and `agent` on the branch. `count_again` is yours.
while True:
    store.execute_command("BRANCH.REFRESH", "try-1", "FIELDS", "ONCONFLICT", "PARENT")
    count_again(agent)
    if store.execute_command("BRANCH.MERGE", "try-1", "IFCURRENT")[0] == "MERGED":
        break
```

### Replace, don't mix

A merge only brings over what the branch changed. If several branches each hold another complete solution to the same problem, merging a second one keeps what the first one changed in all other keys, also with `ONCONFLICT BRANCH`, and the mix of both can be wrong. So compare the branches and merge only the best one, with `IFCURRENT`. If another one is in the parent already, refresh your branch, store the whole solution in it again, and then merge with `IFCURRENT`.

## After a merge

The branch stays, and the next merge only looks at later changes. It doesn't pick up what others changed in the parent, so refresh it for that.

Names have up to 100 letters, digits, dots, dashes and underscores, and can't start with a dot.
