# Commands

Everything that you can send to Tortoise. Each command links to its description, with all options, the answer and an example.

The descriptions show commands as you type them for [the command line tool](connect.md#from-the-command-line). In Python, `tortoise KV.GET user:1` is `store.call("KV.GET", "user:1")`.

In the descriptions, `[ ]` marks what you can leave out, `|` separates alternatives, and `...` means that you can repeat what is before it. A command or option that isn't described here is an error, never ignored.

## Keys

<div class="filterable" data-label="Filter key commands">

| Command | What it does |
| --- | --- |
| [`GET`](commands-keys.md#get), [`MGET`](commands-keys.md#mget) | Read one value or several |
| [`SET`](commands-keys.md#set), [`MSET`](commands-keys.md#mset) | Store one value or several |
| [`DEL`](commands-keys.md#del) | Delete keys |
| [`EXISTS`](commands-keys.md#exists) | Count which keys exist |
| [`KV.GET`](commands-keys.md#kvget) | Read a value with its version |
| [`KV.SET`](commands-keys.md#kvset), [`KV.DEL`](commands-keys.md#kvdel) | Change a key only if it has a certain version |
| [`KV.UPDATE`](commands-keys.md#kvupdate) | Change several keys, if all conditions hold |
| [`KV.SCAN`](commands-keys.md#kvscan) | List keys in order, also by a field of their values |
| [`KV.CHANGES`](commands-keys.md#kvchanges) | Hear which keys changed |
| [`INDEX.CREATE`](commands-keys.md#indexcreate), [`INDEX.LIST`](commands-keys.md#indexlist), [`INDEX.DROP`](commands-keys.md#indexdrop) | Store an index of a field |

</div>

## Branches

<div class="filterable" data-label="Filter branch commands">

| Command | What it does |
| --- | --- |
| [`BRANCH.CREATE`](commands-branches.md#branchcreate) | Make a branch |
| [`BRANCH.LIST`](commands-branches.md#branchlist) | List all branches |
| [`BRANCH.CHANGES`](commands-branches.md#branchchanges) | See what a branch changed |
| [`BRANCH.MERGE`](commands-branches.md#branchmerge) | Bring its changes into its parent |
| [`BRANCH.REFRESH`](commands-branches.md#branchrefresh) | Take in what is new in its parent |
| [`BRANCH.EXPIRE`](commands-branches.md#branchexpire) | Drop it at a later time |
| [`BRANCH.DROP`](commands-branches.md#branchdrop) | Delete it now |

</div>

## Vectors

<div class="filterable" data-label="Filter vector commands">

| Command | What it does |
| --- | --- |
| [`VADD`](commands-vectors.md#vadd), [`VREM`](commands-vectors.md#vrem) | Add or remove a vector |
| [`VSIM`](commands-vectors.md#vsim) | Find the most similar vectors |
| [`VEC.SEARCH`](commands-vectors.md#vecsearch) | Find by words, or by words and a vector |
| [`VSETATTR`](commands-vectors.md#vsetattr), [`VGETATTR`](commands-vectors.md#vgetattr) | Change or read attributes |
| [`VEMB`](commands-vectors.md#vemb), [`VISMEMBER`](commands-vectors.md#vismember), [`VRANGE`](commands-vectors.md#vrange) | Read a vector, check for one, or list their names |
| [`VCARD`](commands-vectors.md#vcard), [`VDIM`](commands-vectors.md#vdim), [`VINFO`](commands-vectors.md#vinfo) | Ask about the size of a set |
| [`VEC.CREATE`](commands-vectors.md#veccreate), [`VEC.LIST`](commands-vectors.md#veclist), [`VEC.DROP`](commands-vectors.md#vecdrop) | Make, list or delete whole sets |

</div>

## Tokens and backups

<div class="filterable" data-label="Filter server commands">

| Command | What it does |
| --- | --- |
| [`TOKEN.CREATE`](commands-server.md#tokencreate), [`TOKEN.LIST`](commands-server.md#tokenlist), [`TOKEN.REVOKE`](commands-server.md#tokenrevoke) | Manage access |
| [`BACKUP.CREATE`](commands-server.md#backupcreate), [`BACKUP.LIST`](commands-server.md#backuplist) | Make and list backups |

</div>

## Pages

Commands that can have a long answer return it in pages: `KV.SCAN`, `BRANCH.CHANGES`, `VEC.LIST`, and previews of a merge or refresh. Pass `next` from one page as `START` to get the next one, until `next` is null:

```python
import tortoise_client

store = tortoise_client.connect("tortoise://127.0.0.1:8089", text=True)
store.call("MSET", "user:1", "Ada", "user:2", "Grace")

start = ""
while start is not None:
    page = store.call("KV.SCAN", "PREFIX", "user:", "START", start)
    for item in page["items"]:
        print(item["key"], item["value"])
    start = page["next"]
```

A page has up to `LIMIT` entries, 100 by default and at most 1,000. It also ends once its keys and values reach 4 MiB. So don't take a short page for the last one. Only `next` tells.

## Several commands together

Commands that are sent in one request take effect together, or not at all, and all see the same moment. In Python, that is [`transact`](connect.md#change-several-things-at-once):

```python
answers = store.transact(["SET", "ticket:1:owner", "Ada"], ["DEL", "queue:1"], ["GET", "user:1"])
print(answers)
# ['OK', 0, 'Ada']
```

| In one request | Commands |
| --- | --- |
| Always | `GET`, `MGET`, `EXISTS`, `SET`, `MSET`, `DEL`, and those for vectors that aren't in the other rows |
| Only if no command in the request writes | `KV.GET`, `KV.SCAN`, `VSIM`, `VEC.SEARCH`, `VRANGE`, `VCARD`, `VINFO` |
| Never | `VEC.LIST`, `VEC.DROP`, and all others |

If one command is refused, nothing is changed. A request can have up to 1,000 commands, and change up to 1,000 keys with 4 MiB in total.

To change keys only if they are still as you have read them, use [`KV.UPDATE`](commands-keys.md#kvupdate).
