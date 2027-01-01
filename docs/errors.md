# Errors and limits

## Errors

An error has a code that programs can check, and a text for people, which can change. After an error, the connection still works, unless the table says something else.

<div class="filterable" data-label="Filter errors">

| Code | Meaning | What to do |
| --- | --- | --- |
| `ERR` | The command can't work as it was sent. | Correct it. |
| `NOAUTH` | The server needs a token. | [Send one.](access.md) |
| `WRONGPASS` | The token isn't valid. It may have expired or been revoked. | Get a new one. |
| `NOPERM` | The token doesn't allow this. | See [what each token allows](access.md#what-a-token-allows). |
| `NOBRANCH` | There is no such branch. | It may have been dropped, or [expired](branches.md#let-branches-expire). |
| `BRANCHEXISTS` | There is a branch with that name already. | Use another name. |
| `NOPARENT` | The branch that it was made from is gone. | It can't be merged or refreshed any more. |
| `OLDPOSITION` | The server doesn't know everything that [changed](watching.md) since then. | Get a new position, and read again. |
| `BUSY` | The server has [too much to do](monitoring.md#overload), or is already making a backup. | Try again later. |
| `READONLY` | This server is [a live copy](live-copy.md). | Write to the first server. |
| `FAILED` | Something is wrong with the server or its disk. | Read the keys to find out whether the change was saved, and look at the server's log. |
| `STOPPING` | The server is being stopped, and ends the connection. | Connect again later. What has no answer wasn't done. |
| `NOPROTO` | The client and the server have versions that don't fit together. The connection ends. | Use the client of the server's version. |

</div>

[Redis clients](redis.md#errors) can get a few more.

### Is it safe to send again?

Yes, unless the error is `FAILED`, or comes from an `INDEX.CREATE`, `INDEX.DROP` or `VEC.DROP` that stopped halfway. All others mean that nothing was changed. In Python, `error.unchanged` tells you.

If the connection breaks before you get an answer, the change may have been made. Read the keys to find out, or use writes that do no harm if they come twice, such as [`KV.SET` with `IFVERSION`](safe-updates.md).

### What isn't an error

`CONFLICTS`, `OUTDATED` and `REFUSED` are answers. No client raises an exception for them, so check the `status` of `BRANCH.MERGE`, `BRANCH.REFRESH` and `KV.UPDATE`.

## Limits

<div class="filterable" data-label="Filter limits">

| What | Limit |
| --- | --- |
| A key | 16 KiB of UTF-8 text that doesn't start with a NUL character |
| A value | 4 MiB of any bytes |
| An update or a transaction | 1,000 keys, and 4 MiB in total |
| Conditions in a `KV.UPDATE` | 1,000 |
| Commands in one request | 1,000 |
| Keys that one merge can `RESOLVE` | 1,000 |
| The name of a branch | 100 letters, digits, dots, dashes and underscores, not starting with a dot, and not `default` |
| Stored indexes | 16 per branch |
| The numbers of a vector | 32,768 |
| Results of a search | 1,000 |
| `KV.CHANGES` with `WAIT` | An hour |
| Connected clients | 10,000 |

</div>

For more changes at once, make them in a branch and merge it, which is also all or nothing.
