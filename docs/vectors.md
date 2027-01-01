# Vector search

An embedding model turns a text or an image into a vector, a list of numbers. Things with a similar meaning get vectors that are close to each other. Tortoise stores such vectors in sets, and finds those that are most similar to another one.

## Store and search

```python
import json
import struct
import tortoise_client

store = tortoise_client.connect("tortoise://127.0.0.1:8089", text=True)

def vector(numbers):
    return struct.pack(f"<{len(numbers)}f", *numbers)

store.call("VADD", "facts", "FP32", vector([0.1, 0.9, 0.2]), "fact-1",
           "SETATTR", json.dumps({"status": "active", "tags": ["food"]}))
store.call("VADD", "facts", "FP32", vector([0.8, 0.1, 0.3]), "fact-2",
           "SETATTR", json.dumps({"status": "old", "tags": []}))

found = store.call("VSIM", "facts", "FP32", vector([0.2, 0.8, 0.1]), "WITHSCORES", "COUNT", 5)
for item in found:
    print(item["element"], round(item["score"], 3))
# fact-1 0.993
# fact-2 0.689
```

- `facts` is the name of the set. The first `VADD` makes it.
- `fact-1` is the name of the element. Use the key or ID of the thing that the vector stands for.
- The numbers come from your embedding model. Use the same model for what you store and what you search for.
- `FP32` takes the numbers as bytes, which the function `vector` makes. `VALUES 3 0.1 0.9 0.2` takes them as text, which is slower, but easier to type.

## Filter by attributes

Give elements attributes, as above with `SETATTR`, and search only among those that match:

```python
found = store.call("VSIM", "facts", "FP32", vector([0.2, 0.8, 0.1]),
                   "FILTER", '.status == "active" and "food" in .tags')
print(found)
# [{'element': 'fact-1'}]
```

A filter can have `==`, `!=`, `<`, `<=`, `>`, `>=`, `in`, `and`, `or`, `not`, arithmetic and parentheses. These are the same [expressions as in Redis](https://redis.io/docs/latest/develop/data-types/vector-sets/filtered-search/).

> [!NOTE]
> - An element without one of the fields is never found, even with `or`.
> - `not` applies only to what is right behind it, so write `not (.year == 1999)`.

## Search in a branch

Each [branch](branches.md) has its own view of the vectors. You can change them there, search the result, and merge or drop it, just like keys. The branches share the vectors that they have in common, on disk and in memory. A merge works for each vector by itself.

## Save a vector together with its text

Send both in [one request](commands.md#several-commands-together), and either both are saved or neither:

```python
store.transact(
    ["SET", "fact:3", "Soup is best in winter"],
    ["VADD", "facts", "FP32", vector([0.2, 0.7, 0.4]), "fact:3"],
)
```

## Scores

How to compare two vectors depends on your embedding model. Use what its maker recommends. `VADD` makes sets that compare by cosine, which fits most models. For the others, make the set first with [`VEC.CREATE`](commands-vectors.md#veccreate). It can't be changed later.

| Distance | Score | With `EPSILON 0.2` |
| --- | --- | --- |
| `COSINE` | From 1 for the same direction, over 0.5 for unrelated vectors, to 0 for opposite ones: (1 + cosine similarity) / 2. The length of a vector doesn't matter. | Leaves out scores below 0.8 |
| `DOT` | The dot product. Higher is more similar. | An error |
| `EUCLIDEAN` | The distance between the two. **Lower** is more similar, and 0 is the same. | Leaves out scores above 0.2 |

## Speed and memory

Every search looks at the whole set, so it takes time in proportion to its size. These are times for vectors with 768 numbers on a machine with 4 cores:

| Vectors in the set | One search | The first search after a start |
| --- | --- | --- |
| 20,000 | about 1 ms | |
| 50,000 | | about 0.1 s |
| 150,000 | 3.5 ms | |
| 340,000 | | 0.6 s, or 3 s if the files aren't in the system's cache |

**Exact results.** A search first compares short codes of the vectors, with 4 bits per number, and then reads the few best ones from disk to compare them exactly. So the scores are exact, and the chance that a search misses a vector is below one in a million.

**Memory.** Vectors that were searched stay in memory, up to [`TORTOISE_VECTOR_MEMORY_MB`](settings.md). 340,000 vectors with 768 numbers take about 225 MB, with their names and attributes. Vectors with 128 numbers or fewer aren't shortened. If the memory isn't enough, the rest is read from disk for each search, which is slower.

**Many searches.** In sets of more than a few thousand vectors, a search uses all cores that no other search uses. As many searches run at once as there are cores, and others wait. If too many wait, a search gets a `BUSY` error. Other commands can take a millisecond or two longer meanwhile. A search stops if its client closes the connection.

**What makes it slower.** Filters add little, unless they rule out nearly everything. They are fastest if the attributes of an element are no longer than 1,024 bytes. Searches also take longer if thousands of vectors are nearly the same.

## See also

- [Search by words](text-search.md), alone or together with vectors
- [Commands for vectors](commands-vectors.md)
- [Architecture: Vectors, BM25 & field indexes](architecture-indexes.md) for 4-bit RaBitQ quantization, AVX2 scanning, and `Packed` filters
