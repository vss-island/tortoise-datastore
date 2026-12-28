# Tortoise data store

To run the actix web server:

```cargo run --bin server```

Make sure that RUST_LOG is set in your environment variables to print the tracing logs.

```export RUST_LOG=server=3```

## Key-value API

Keys and values are UTF-8 text. Percent-encode special characters in keys.

| Request | Result |
|---|---|
| `PUT /kv/{key}` | Stores the request body as the value. Returns 204. |
| `GET /kv/{key}` | Returns the value, or 404. |
| `DELETE /kv/{key}` | Returns 204, or 404 if the key doesn't exist. |
| `GET /kv` | Lists keys and values in key order. |

`GET /kv` accepts these query parameters, all optional:

- `prefix`: only keys that start with this text.
- `start`: first key to return, inclusive.
- `end`: stop before this key.
- `limit`: how many to return, from 1 to 1000. The default is 100.

```json
{"items": [{"key": "user:1", "value": "Ada"}], "next": "user:2"}
```

`next` is null on the last page. Otherwise, send it as `start` to get the next page.

Probe readings are stored under their probe id in the same set of keys, so they show up here too.
