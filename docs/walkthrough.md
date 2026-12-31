# Tutorial: two agents, one set of tickets

One agent sets the priority of support tickets, and another assigns them to people. Both change the same records at the same time. Each works in its own branch, and nothing they do counts until you merge it.

It takes about ten minutes. You will review a branch, merge it, combine two changes to the same record, and settle a conflict.

[Start the server](quickstart.md#1-start-the-server), start Python in the folder `clients/python`, and paste the steps into that one session. The answers that you should see are in the comments. The keys start with `ticket:`, so use a store that has none, as the last step deletes these.

## 1. Store the tickets

```python
import json
import tortoise_client

store = tortoise_client.connect("tortoise://127.0.0.1:8089", text=True)
store.call(
    "MSET",
    "ticket:1", json.dumps({"title": "Login fails", "priority": None, "owner": None}),
    "ticket:2", json.dumps({"title": "Typo on the home page", "priority": None, "owner": None}),
)
```

## 2. Give each agent a branch

```python
store.call("BRANCH.CREATE", "triage", "EXPIRESIN", 86400)
store.call("BRANCH.CREATE", "assign", "EXPIRESIN", 86400)

triage = store.branch("triage")
assign = store.branch("assign")
```

Each reads and writes as if it had the store to itself. `EXPIRESIN` drops the branch after a day, in case nobody cleans up.

Real agents run somewhere else, and need nothing but the address of their branch, such as `tortoise://127.0.0.1:8089/triage`. The address alone doesn't stop an agent from using another branch. For that, give it [a token](access.md).

## 3. Let them work

These lines stand in for the two agents:

```python
def change(agent, key, **fields):
    agent.call("SET", key, json.dumps({**json.loads(agent.call("GET", key)), **fields}))

change(triage, "ticket:1", priority="high")
change(triage, "ticket:2", priority="low")
change(assign, "ticket:1", owner="Ada")

print(store.call("GET", "ticket:1"))
# {"title": "Login fails", "priority": null, "owner": null}
```

`main` is unchanged.

## 4. Review the first branch and merge it

```python
page = store.call("BRANCH.CHANGES", "triage")
for item in page["changes"]:
    print(item["key"], item["before"], "->", item["after"])

print(store.call("BRANCH.MERGE", "triage"))
# {'status': 'MERGED', 'count': 2}
```

If you don't like what you see, drop the branch instead, and `main` never knew about it.

`BRANCH.CHANGES` answers in pages. `page["next"]` is `None` here because there is only one, otherwise pass it as `START` to get the next.

## 5. Combine work on the same record

Both agents changed `ticket:1`, so merging the second branch is a conflict:

```python
answer = store.call("BRANCH.MERGE", "assign")
print(answer["status"], answer["count"])
# CONFLICTS 1
```

That is an answer and not an exception, and nothing was merged. Always check the status.

The agents set different fields, though. `FIELDS` combines JSON objects field by field, and `PREVIEW` shows the result without changing anything:

```python
print(store.call("BRANCH.MERGE", "assign", "FIELDS", "PREVIEW"))
# {'status': 'PREVIEW', 'next': None, 'changes': [{'key': 'ticket:1',
#   'before': '{"title": "Login fails", "priority": "high", "owner": null}',
#   'after': '{"title":"Login fails","priority":"high","owner":"Ada"}'}]}

print(store.call("BRANCH.MERGE", "assign", "FIELDS"))
# {'status': 'MERGED', 'count': 1}
```

Only use `FIELDS` if the fields of a record don't depend on each other. If a closed ticket must not have an owner, for example, combining "closed" from one side with "owner" from the other breaks that rule.

## 6. Settle a real conflict

Now both sides give the second ticket to different people:

```python
change(store, "ticket:2", owner="Grace")
change(assign, "ticket:2", owner="Ada")

answer = store.call("BRANCH.MERGE", "assign", "FIELDS")
conflict = answer["conflicts"][0]
print(answer["status"], conflict["key"], conflict["branch"], conflict["parent"])
# CONFLICTS ticket:2 {... "owner": "Ada"} {... "owner": "Grace"}
```

Decide for this key, and pass the version of the parent's value that you saw. If someone changes it again in the meantime, you get a conflict again instead of overwriting their work:

```python
print(store.call(
    "BRANCH.MERGE", "assign", "FIELDS", "RESOLVE", "ticket:2", conflict["version"], "PARENT"))
# {'status': 'MERGED', 'count': 0}
print(store.call("GET", "ticket:2"))
# {"title": "Typo on the home page", "priority": "low", "owner": "Grace"}
```

`PARENT` keeps what is in `main`, so no key changed. `BRANCH` would have used the agent's value.

## 7. Clean up

```python
store.call("BRANCH.DROP", "triage")
store.call("BRANCH.DROP", "assign")
store.call("DEL", "ticket:1", "ticket:2")
```

## When to use a branch, and when not

A branch fits work that someone checks before it counts, work that may be thrown away, and changes to more than 1,000 keys that must appear all at once.

For small changes that should count right away, agents can write to `main` directly. [Safe updates](safe-updates.md) keep them from overwriting each other.

If several agents each work out a *complete* solution to the same problem, merge only the best one. Merging a second one can mix the two, see [Replace, don't mix](conflicts.md#replace-dont-mix).

## Next

- [Branches](branches.md): the whole life of a branch, step by step.
- [Settle conflicts](conflicts.md): which way to use when both sides changed the same key.
- [Commands](commands.md): everything else that you can send.
- [Limit access](access.md): hold agents to their branch.
