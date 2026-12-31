# The protocol

What Tortoise and its clients say to each other, for people who write a client. If you use one, you only need [Commands](commands.md).

There are clients in [Rust](../src/client.rs) and [Python](../clients/python/tortoise_client.py). The one in Python is short, and shows all that a simple client needs. Tortoise also understands [the protocol of Redis](redis.md) on the same port.

- [In short](#in-short)
- [Start of a connection](#start-of-a-connection)
- [Requests](#requests)
- [Answers](#answers)
- [Errors, and what is safe to repeat](#errors-and-what-is-safe-to-repeat)
- [End of a connection](#end-of-a-connection)
- [Limits](#limits)
- [Why it is like this](#why-it-is-like-this)

## In short

- A connection is a TCP connection, or a TLS one, on port 8089 by default. An address is `tortoise://host:port/branch`, or `tortoises://` for TLS. The port and the branch can be left out. A token is never part of it, because addresses end up in logs.
- Each request names its branch. The connection remembers nothing but who the client is.
- Each request has a number, which its answer repeats. Answers can come in any order.
- All commands in one request take effect together, or not at all.
- After an error, a client can tell whether it is safe to send the same again.

All numbers are little-endian. A `u32` is a number of 4 bytes, and a *string* is its length as a `u32`, followed by that many bytes.

## Start of a connection

Both sides send this line right away, and don't have to wait for the other's:

```
tortoise/1\n
```

The number is the version of the protocol. A server that doesn't speak the client's version sends its own line and the error `NOPROTO`, and ends the connection. There is nothing else to agree on.

If the server has [tokens](access.md), the first request must be `AUTH`, with the token as its only argument. It can be sent together with the line above. A client has 10 seconds for that. A connection can send another token later. On a server without tokens, `AUTH` accepts any.

## Requests

```
u32      length of all that follows
u32      number of the request
string   branch, in UTF-8
u32      how many commands
for each command:
  u32      how many parts
  string   for each part: first the name, and then the arguments
```

Reading `user:1` in the branch `try-1`, as request 7:

```
26 00 00 00                           38 bytes follow
07 00 00 00                           request 7
05 00 00 00  74 72 79 2d 31           "try-1"
01 00 00 00                           one command
02 00 00 00                           with two parts
03 00 00 00  47 45 54                 "GET"
06 00 00 00  75 73 65 72 3a 31        "user:1"
```

- **Number:** any except 0. Give each request that has no answer yet one of its own. The server only repeats it.
- **Branch:** if it is empty, that is the branch that the token is limited to, or else `main`. A few commands, such as `BRANCH.LIST` and `TOKEN.LIST`, don't work on a branch and ignore it.
- **Commands:** those in [Commands](commands.md) and [Vectors](vectors.md), and `PING`, which is answered with `PONG`. Numbers in arguments are written as text, such as `100`.
- **More than one command:** they take effect together, or none does. That works for [these commands](commands.md#several-commands-together). The answer is a list with one answer for each. If one is refused, the answer is a single error.

Send as many requests as you like without waiting. The server works on several at once, so **they can take effect in any order**. If one depends on another, put both into one request, or wait for the answer to the first. A `KV.CHANGES` that waits doesn't hold up others.

Keep reading while you send. The server stops reading if its answers pile up, so a client that only sends can get stuck.

## Answers

```
u32      length of all that follows
u32      number of the request
value
```

A value starts with a byte that says what it is:

| Byte | Meaning | Followed by |
| --- | --- | --- |
| `N` | Null | |
| `T`, `F` | True, false | |
| `I` | A whole number, 0 or more | 8 bytes |
| `D` | A decimal number | 8 bytes, IEEE 754 |
| `S` | Text in UTF-8, such as `OK` or a key | A string |
| `B` | Any bytes, such as the value of a key | A string |
| `L` | A list | How many values, as a `u32`, and the values |
| `M` | Named fields | How many, as a `u32`, and for each its name as a string, and its value |
| `E` | An error | Its code as a string, a text for people as a string, and a byte that is 1 if [nothing was changed](#errors-and-what-is-safe-to-repeat) |

So the answer to the request above can be:

```
0c 00 00 00  07 00 00 00  42  03 00 00 00  41 64 61        request 7: bytes, "Ada"
```

**Ignore fields that you don't know.** Later versions can add some without a new version of the protocol. Anything else that isn't described here is an error, and a client should then close the connection.

## Errors, and what is safe to repeat

[The codes](commands.md#errors) are for programs, and the texts can change.

| What happened | Was anything changed? |
| --- | --- |
| An error whose last byte is 1 | No. It is safe to send the same again. |
| An error whose last byte is 0 | Perhaps. This is `FAILED`, or a command that does its work in several steps, such as `INDEX.CREATE`. |
| An error for request 0, and no answer to yours | No. |
| The connection broke, and there is no answer to yours | Perhaps. |

Where the answer is "perhaps", read the keys to find out. Or use writes that do no harm if they come twice, such as [`KV.SET` with `IFVERSION`](safe-updates.md).

## End of a connection

An error with the number 0 belongs to the connection. It is the last thing that the server sends, after the answers to all requests that it has worked on:

| Code | Meaning |
| --- | --- |
| `STOPPING` | The server is being stopped. Send what has no answer to it once it is back, or to the server that takes over. |
| `NOPROTO` | It doesn't speak this version. |
| `ERR` | The client sent something that isn't a request, or took too long. |

A client can close the connection at any time. The server then stops reads and searches that nobody waits for, but still makes the changes that it has started on. It may not have read all requests by then. There is no other way to cancel a request.

## Limits

| What | Limit | Beyond it |
| --- | --- | --- |
| A request | 4 MiB for the largest value, 64 KiB for the rest, and 64 KiB for lengths | An error for that request |
| Commands in a request | 1,000, with 8,192 parts together | An error for that request |
| Any frame | 512 MiB | The connection ends |
| Before a token | 4 KiB | The connection ends |
| Time for a request to arrive | 30 seconds | The connection ends |
| Work on requests of one connection at once | 16 pieces. Up to 128 reads or writes that arrive together for the same branch count as one. | The server reads no more until one is done |
| Answers that a client has asked for but not read | 16 MiB, and for more, 256 MiB for all clients together | `BUSY` for reads |
| `KV.CHANGES` that wait, per connection | 100 | An error for that request |
| An answer | 64 MiB | A client can close the connection. Nearly all answers are below 10 MiB. |

Check that a length fits into 32 bits before you send it.

## Why it is like this

Before designing this, we looked at what others have learned from their protocols. These are the choices that came out of it.

**Each request names its branch.** In many protocols, a connection has a current database or schema. With a pool of connections, a setting that one user made then applies to the next one. PostgreSQL users have [ended up in the wrong schema](https://www.postgresql.org/message-id/18928-b85f8c68121fd98b@postgresql.org) that way, and some Redis clients [write to the wrong branch](redis.md#connect) here. Cassandra lets [each query name its keyspace](https://apache.googlesource.com/cassandra/+/trunk/doc/native_protocol_v5.spec). Here, there is no other way.

**Requests have numbers.** Cassandra and [HTTP/2](https://www.rfc-editor.org/rfc/rfc9113.html) do the same. A slow search or a client that waits for changes holds up nothing else, and one connection is enough. A large answer still delays those behind it, because TCP keeps the order of bytes. That is one reason why answers are limited to pages.

**The client learns what surely didn't happen.** If a connection breaks, [nothing is known about requests without an answer](https://docs.tigerbeetle.com/reference/sessions/). HTTP/2 has a message for the end of a connection which tells the requests that weren't worked on, so that they can be repeated. The error for request 0 does this here, and each error tells it for its own request.

**Lengths come first.** Then values can hold any bytes, and nothing has to be escaped or searched for its end, as [RFC 3117](https://www.rfc-editor.org/rfc/rfc3117.html) explains. The danger is a length that doesn't fit: a client for PostgreSQL let attackers [put their own messages](https://osv.dev/vulnerability/CVE-2024-27304) inside a value of 4 GB. So the server refuses large requests by their length alone, and both clients refuse to send a length that is too long.

**Answers have types and names.** Clients don't need to know a command to show its answer well, which was also [the reason for version 3 of Redis' protocol](https://www.antirez.com/news/125).

**Mistakes end the connection.** Servers that guess what a wrong message means make every later server guess the same, which [RFC 9413](https://www.rfc-editor.org/rfc/rfc9413.html) calls protocol decay. The reason is always sent first.

**There is one version number, and nothing to negotiate.** Extension points that nobody uses [stop working](https://www.rfc-editor.org/rfc/rfc9170.html), because somebody relies on them being unused. PostgreSQL [had that problem](https://wiki.postgresql.org/wiki/Grease) with a part of its protocol. So there is only one: new fields in answers.

**What was left out:**

- *Checksums.* TLS has them, and Tortoise checks what it reads from disk.
- *Compression and columns.* They [help with large results](https://core.ac.uk/download/301634658.pdf), and answers here are pages of at most a few MiB.
- *Commands as numbers instead of names.* It would save a few bytes and make everything harder to read.
