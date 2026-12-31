# Commands for tokens and backups

## Tokens

[Limit access](access.md) explains how to use tokens. These commands need the admin token.

### TOKEN.CREATE

```text
TOKEN.CREATE branch READ | WRITE [EXPIRESIN seconds]
```

Makes a token for one branch, or for all of them if you pass `*`. [This table](access.md#what-a-token-allows) shows what it then allows. Without `EXPIRESIN`, it works until you revoke it.

**Answer:** the `token` itself, its `id`, its `branch` and `access`, and when it was made and expires, in seconds since 1970. The server doesn't keep the token, only a hash, so this is the only time that you see it.

```sh
tortoise BRANCH.CREATE try-1
# OK
tortoise TOKEN.CREATE try-1 WRITE EXPIRESIN 3600
# {
#   "token": "tortoise_a73531befa8be088_50c657ed237e6499108bdbe54d64a04467d2652842c38615128d23b8f480525c",
#   "id": "a73531befa8be088",
#   "branch": "try-1",
#   "access": "write",
#   "created_at": 1798683621,
#   "expires_at": 1798687221
# }
```

### TOKEN.LIST

```text
TOKEN.LIST
```

**Answer:** all tokens, with the same fields but without the token itself.

### TOKEN.REVOKE

```text
TOKEN.REVOKE id
```

Makes a token stop working at once.

**Answer:** true, or false if there is no such token.

```sh
tortoise TOKEN.REVOKE a73531befa8be088
# true
```

## Backups

[Backups](backups.md) explains how to set them up and restore one.

### BACKUP.CREATE

```text
BACKUP.CREATE
```

Copies the whole store as it is at this moment. Reads and writes go on meanwhile.

**Answer:** once the backup is complete and has been read back, its `name`, how many `branches` and `data_files` it has, its size in `bytes`, and how many of those are new since the backup before, as `new_bytes`.

```sh
tortoise BACKUP.CREATE
# {"name":"20261231T022021.957Z","branches":2,"data_files":0,"bytes":1957,"new_bytes":1957}
```

### BACKUP.LIST

```text
BACKUP.LIST
```

**Answer:** the names of all complete backups, oldest first.

```sh
tortoise BACKUP.LIST
# ["20261231T022021.957Z"]
```
