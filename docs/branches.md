# Branches

A branch is a separate view of all the data. Work in it changes nothing for others until you merge it. This page goes through the life of a branch. If the idea is new to you, read [How it works](concepts.md#branches) first, or follow [the tutorial](walkthrough.md).

![main goes on while two branches change their own copies. One is merged into main, and the other is dropped.](images/branches.svg)

## Make a branch and work in it

```sh
tortoise SET user:1 Ada
# OK
tortoise BRANCH.CREATE try-1 EXPIRESIN 86400
# OK
tortoise -b try-1 SET user:1 'Ada Lovelace'
# OK
```

The branch starts with everything that is in `main`. You can also make a branch from another one, with `FROM`. Then that is its parent, and it is merged into that.

Making a branch takes the same short time however much data there is, because it copies nothing.

## Keep an agent in its branch

To keep an agent away from `main`, give it the address of its branch:

```text
tortoise://127.0.0.1:8089/try-1
```

The agent doesn't have to know about branches. On its own, the address prevents mistakes but not attacks, because the agent could use another one. To enforce it, also give the agent [a token for that branch](access.md).

## Look before you merge

See what the branch did:

```sh
tortoise BRANCH.CHANGES try-1
# {"next":null,"changes":[{"key":"user:1","before":"Ada","after":"Ada Lovelace"}]}
```

Others may have changed the parent in the meantime. To see what a merge would do to it as it is now, add `PREVIEW` to the merge, with all the other options that you want to use:

```sh
tortoise BRANCH.MERGE try-1 PREVIEW
# {"status":"PREVIEW","next":null,"changes":[{"key":"user:1","before":"Ada","after":"Ada Lovelace"}]}
```

If the merge would be refused, the preview gives the same answer as the merge. To see the rest despite conflicts, add `ONCONFLICT PARENT`.

> [!NOTE]
> Both sides can change after the preview, and its pages are not all from the same moment. To merge just what you saw, let nobody write to the branch, and use [`IFCURRENT`](conflicts.md#merge-only-what-you-checked) for all pages of the preview and for the merge.

## Merge it, or drop it

```sh
tortoise BRANCH.MERGE try-1
# {"status":"MERGED","count":1}
```

All changes appear in the parent at the same moment. **Always check the `status`.** If both sides changed the same key, it is `CONFLICTS`, and nothing was merged. [Settle conflicts](conflicts.md) shows what to do then.

If you don't want the changes, drop the branch without merging it. That is also how you clean up after a merge:

```sh
tortoise BRANCH.DROP try-1
# OK
```

## Keep using a branch

A branch stays after a merge, and the next merge only looks at later changes. But it doesn't pick up what others changed in the parent. For that, refresh it. It keeps its own changes:

```sh
tortoise BRANCH.CREATE long-task
# OK
tortoise SET user:2 Grace
# OK
tortoise BRANCH.REFRESH long-task
# {"status":"REFRESHED","count":0}
tortoise -b long-task GET user:2
# Grace
```

A refresh can have conflicts too. It is a good time to settle them, because it changes nothing in the parent, and you can check the result before you merge.

## Let branches expire

Agents can crash or forget to clean up, and each branch that they leave behind keeps [old data on disk](sizing.md#disk-space). So give every branch a time to live, with `EXPIRESIN` when you make it. This gives it another day from now:

```sh
tortoise BRANCH.EXPIRE long-task 86400
# OK
```

Using or merging a branch doesn't give it more time. Once the time is over, the server drops the branch within a few seconds, with its unmerged changes and [its tokens](access.md), just like `BRANCH.DROP`.

This goes by the clock of the server. If the server was stopped at that time, it drops the branch when it starts again, also if it starts from a [backup](backups.md).

## How long things take

| What | Takes |
| --- | --- |
| Making or dropping a branch | The same short time, however much data there is |
| `BRANCH.CHANGES` and previews | In proportion to what the branch changed, about a second for 300,000 keys |

As many of these comparisons run at once as the machine has cores, and others wait. If too many wait, they get a `BUSY` error. They stop if their client closes the connection.

## See also

- [Settle conflicts](conflicts.md)
- [Commands for branches](commands-branches.md), with all options
- [When to use a branch, and when not](walkthrough.md#when-to-use-a-branch-and-when-not)
- [Architecture: Branching & 3-way merge](architecture-branching.md) for persistent `imbl::OrdMap` sharing and diff internals
