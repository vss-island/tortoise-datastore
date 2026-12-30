# Walkthrough: two agents, one set of tickets

One agent sets the priority of support tickets, and another assigns them to people. Both change the same records at the same time. Each works in its own branch, and nothing they do counts until you merge it.

[Start the server](../README.md#run-it), run `pip install redis`, and paste the steps into one Python session. The answers that you should see are in the comments. The keys start with `ticket:`, so use a store that has none, as the last step deletes these.

## 1. Store the tickets

```python
import json
import redis

def connect(branch):
    return redis.from_url(f"redis://{branch}:x@127.0.0.1:8089", decode_responses=True)

store = connect("main")
store.mset({
    "ticket:1": json.dumps({"title": "Login fails", "priority": None, "owner": None}),
    "ticket:2": json.dumps({"title": "Typo on the home page", "priority": None, "owner": None}),
})
```

## 2. Give each agent a branch

```python
store.execute_command("BRANCH.CREATE", "triage", "EXPIRESIN", 86400)
store.execute_command("BRANCH.CREATE", "assign", "EXPIRESIN", 86400)

triage = connect("triage")
assign = connect("assign")
```

An agent needs nothing but the address of its branch, and reads and writes as if it had the store to itself. `EXPIRESIN` drops the branch after a day, in case nobody cleans up.

Keep the `x` in the address. It stands for a password, and without one some clients [ignore the branch](commands.md#connect) and write to `main`.

The address alone doesn't stop an agent from switching to another branch. For that, give it [a token](access.md).

## 3. Let them work

These lines stand in for the two agents:

```python
def change(agent, key, **fields):
    agent.set(key, json.dumps({**json.loads(agent.get(key)), **fields}))

change(triage, "ticket:1", priority="high")
change(triage, "ticket:2", priority="low")
change(assign, "ticket:1", owner="Ada")

print(store.get("ticket:1"))
# {"title": "Login fails", "priority": null, "owner": null}
```

`main` is unchanged.

## 4. Review the first branch and merge it

```python
next_key, changes = store.execute_command("BRANCH.CHANGES", "triage")
for key, before, after in changes:
    print(key, before, "->", after)

print(store.execute_command("BRANCH.MERGE", "triage"))
# ['MERGED', 2]
```

If you don't like what you see, drop the branch instead, and `main` never knew about it.

`BRANCH.CHANGES` answers in pages. `next_key` is `None` here because there is only one, otherwise pass it as `START` to get the next.

## 5. Combine work on the same record

Both agents changed `ticket:1`, so merging the second branch is a conflict:

```python
answer = store.execute_command("BRANCH.MERGE", "assign")
print(answer[0], answer[1])
# CONFLICTS 1
```

That is an answer and not an exception, and nothing was merged. Always check the first word.

The agents set different fields, though. `FIELDS` combines JSON objects field by field, and `PREVIEW` shows the result without changing anything:

```python
print(store.execute_command("BRANCH.MERGE", "assign", "FIELDS", "PREVIEW"))
# ['PREVIEW', None, [['ticket:1',
#   '{"title": "Login fails", "priority": "high", "owner": null}',
#   '{"title":"Login fails","priority":"high","owner":"Ada"}']]]

print(store.execute_command("BRANCH.MERGE", "assign", "FIELDS"))
# ['MERGED', 1]
```

Only use `FIELDS` if the fields of a record don't depend on each other. If a closed ticket must not have an owner, for example, combining "closed" from one side with "owner" from the other breaks that rule.

## 6. Settle a real conflict

Now both sides give the second ticket to different people:

```python
change(store, "ticket:2", owner="Grace")
change(assign, "ticket:2", owner="Ada")

status, count, conflicts = store.execute_command("BRANCH.MERGE", "assign", "FIELDS")
key, before, in_branch, in_parent, version = conflicts[0]
print(status, key, in_branch, in_parent)
# CONFLICTS ticket:2 {... "owner": "Ada"} {... "owner": "Grace"}
```

Decide for this key, and pass the version of the parent's value that you saw. If someone changes it again in the meantime, you get a conflict again instead of overwriting their work:

```python
print(store.execute_command(
    "BRANCH.MERGE", "assign", "FIELDS", "RESOLVE", key, version, "PARENT"))
# ['MERGED', 0]
print(store.get("ticket:2"))
# {"title": "Typo on the home page", "priority": "low", "owner": "Grace"}
```

`PARENT` keeps what is in `main`, so no key changed. `BRANCH` would have used the agent's value.

## 7. Clean up

```python
store.execute_command("BRANCH.DROP", "triage")
store.execute_command("BRANCH.DROP", "assign")
store.delete("ticket:1", "ticket:2")
```

## When to use a branch, and when not

A branch fits work that someone checks before it counts, work that may be thrown away, and changes to more than 1,000 keys that must appear all at once.

For small changes that should count right away, agents can write to `main` directly. [Safe updates](safe-updates.md) keep them from overwriting each other.

If several agents each work out a *complete* solution to the same problem, merge only the best one. Merging a second one can mix the two, see [Replace, don't mix](branches.md#replace-dont-mix).

## Next

- [Branches](branches.md): merge only what you checked, and take in changes from the parent.
- [Commands](commands.md): everything else that you can send.
- [Limit access](access.md): hold agents to their branch.
