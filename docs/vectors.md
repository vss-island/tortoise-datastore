# Vectors

A vector is a list of numbers, such as the embedding of a text, that is close to the vectors of similar things. Tortoise keeps vectors in sets, and finds those that are most similar to another one. The commands are those of [Redis' vector sets](https://redis.io/docs/latest/develop/data-types/vector-sets/), so clients that have methods for them can use those:

```python
import redis

store = redis.from_url("redis://127.0.0.1:8089", decode_responses=True)
facts = store.vset()
facts.vadd("facts", [0.1, 0.9, 0.2], "fact-1", attributes={"status": "active", "tags": ["food"]})
facts.vadd("facts", [0.8, 0.1, 0.3], "fact-2", attributes={"status": "old", "tags": []})
facts.vsim("facts", [0.2, 0.8, 0.1], with_scores=True, count=5,
           filter='.status == "active" and "food" in .tags')
```

## Commands

| Command | Answer |
| --- | --- |
| `VADD set FP32 bytes \| VALUES count number ... element [SETATTR json]` | 1 if the element is new, or 0 if its vector was replaced. Makes a set that compares by cosine if there is none, and all vectors in it must then have as many numbers as the first. Without `SETATTR`, the element keeps the attributes that it has. |
| `VSIM set ELE element \| FP32 bytes \| VALUES count number ... [WITHSCORES] [WITHATTRIBS] [COUNT count] [EPSILON distance] [FILTER expression]` | The most similar elements, best first, and those with the same score by name. 10 unless `COUNT` says otherwise, and at most 1,000. |
| `VREM set element` | 1, or 0 if there was no such element. |
| `VSETATTR set element json`, `VGETATTR set element` | Changes or reads the attributes, a JSON object. An empty text removes them. |
| `VEMB set element` | The numbers, just as they were stored. |
| `VCARD set`, `VDIM set`, `VINFO set` | How many vectors there are, how many numbers each has, or both. `VCARD` and `VINFO` go through the whole set. |
| `VISMEMBER set element` | 1 or 0. |
| `VRANGE set start end [count]` | Elements by name, from `-` or `[first` or `(before` to `+` or `[last` or `(behind`. Up to 1,000 at once. |

## Scores

Scores depend on how the set compares vectors. Use what the maker of your embedding model recommends. `VADD` makes sets that use the cosine, and `VEC.CREATE` those that use something else. That can't be changed later.

| Distance | Score | `EPSILON 0.2` |
| --- | --- | --- |
| `COSINE` | From 1 for the same direction, over 0.5 for unrelated vectors, to 0 for opposite ones: (1 + cosine similarity) / 2. The length of a vector doesn't matter. | Leaves out scores below 0.8. |
| `DOT` | The dot product. Higher is more similar. | An error. |
| `EUCLIDEAN` | The distance between the two. **Lower** is more similar, and 0 is the same. | Leaves out scores above 0.2. |

## Filters, branches and transactions

- **Filters** are the [expressions of Redis](https://redis.io/docs/latest/develop/data-types/vector-sets/filtered-search/): `==`, `!=`, `<`, `<=`, `>`, `>=`, `in`, `and`, `or`, `not`, arithmetic and parentheses. A vector without one of the fields is never found, even with `or`, and `not` applies only to what is right behind it, so write `not (.year == 1999)`.
- **Branches:** a set can be changed and searched in each branch. The branches share the vectors that they have in common, on disk and in memory. A merge works for each vector, like for any other key.
- **Transactions:** `MULTI` can store a vector together with other keys. To add one only if nothing similar is there, let everyone who adds one also write to the same ordinary key. `WATCH` that key, search, and then add the vector and write to the key in `MULTI`.

## Search by words and vectors together

Vectors find what has a similar meaning, but are bad at names, numbers and error codes. Words find exactly those, but miss what is said differently. `VEC.SEARCH` does both. Put the text into an attribute, and pass the question twice, as words and as a vector:

```sh
redis-cli -p 8089 VADD facts VALUES 3 0.1 0.9 0.2 fact-1 SETATTR '{"text":"The deploy fails with E1042 if the disk is full"}'
redis-cli -p 8089 VEC.SEARCH facts TEXT text "what does E1042 mean" VALUES 3 0.2 0.8 0.1 COUNT 5
```

- **Together:** each search ranks the elements by itself, and an element gets 1 / (60 + rank) points from each of the two. So those that both find come first. This is called reciprocal rank fusion. The score is the sum. From each search, the best 100 count, or four times `COUNT` if that is more.
- **Only words:** leave out the vector. The score then comes from the formula BM25: rare words count more than frequent ones, and a word counts more in a short text. An element needs only one of the words. Its score is above 0, and higher is better.
- **Words** are letters and digits without anything between them, in upper or lower case. Each Chinese or Japanese character is a word. Other forms of a word are different words, so `deploy` doesn't find `deployed`. The vector makes up for that. You can search for up to 256 different words.
- **The attribute** must hold a text or a list of texts. Elements without one are only found by their vector.
- **Filters** and branches work as in `VSIM`. With a filter, only the elements that it lets through count when it comes to how rare a word is.

Nothing has to be set up, and writes don't get slower. The first search in an attribute counts the words of all texts, and keeps that in memory for the next ones, together with the vectors. The words can have up to a quarter of `TORTOISE_VECTOR_MEMORY_MB`. On a machine with 4 cores and with 100,000 texts of about 40 words, later searches took 6 ms by words, and 11 ms by words and vectors together, compared to 3 ms by vectors alone. The words took up 23 MB. Without room for them, a search by words took 27 ms.

## Differences from Redis

- Redis only compares by cosine, so it has no `VEC.CREATE`. It has no `VEC.SEARCH` either, but `FT.HYBRID`, which works on an index of keys.
- Every search looks at all vectors of the set, so it finds the best ones ([almost certainly](#speed-and-memory)). Redis only finds most of them, but is faster in large sets. The options `EF`, `M`, `CAS`, `FILTER-EF`, `TRUTH` and `NOTHREAD` only matter for the way Redis searches, so they change nothing here.
- Vectors are stored as they are, and Redis rounds them by default. Scores can therefore differ slightly. `NOQUANT` is accepted, and `Q8`, `BIN`, `REDUCE` and `VEMB` with `RAW` are errors.
- Sets have names of their own, apart from the keys. `GET`, `SET`, `EXISTS`, `DEL` and `WATCH` don't work on them, so delete a set with `VEC.DROP`. A set stays when its last vector is removed.
- `VEC.DROP` makes the set disappear at once and then deletes its vectors in steps. If a merge brings back the set before the last step, or after a crash in between, the vectors that weren't deleted yet are in it again.
- Names of elements must be UTF-8 text, attributes a JSON object, and numbers finite.
- `VLINKS` and `VRANDMEMBER` don't exist.

## Speed and memory

A search takes time in proportion to the size of the set. In sets of more than a few thousand vectors, it uses all processor cores that no other search uses. With 768 numbers per vector, a single search took about 1 ms for 20,000 vectors and 3.5 ms for 150,000 on a machine with 4 cores. Other commands can take a millisecond or two longer meanwhile. It takes longer if thousands of vectors are the same or nearly so. Filters add little, unless they rule out nearly everything. As many searches run at once as there are cores, and others wait. If too many wait, a search gets a `BUSY` error. Searches stop if their client closes the connection, or its sending side.

Vectors that were searched stay in memory, up to `TORTOISE_VECTOR_MEMORY_MB`. Vectors with more than 128 numbers are kept as codes with 4 bits per number, so 340,000 of the vectors above take about 225 MB with their names and attributes. Filters are fastest if the attributes of a vector are no longer than 1,024 bytes, because only those are kept in a form that is quick to check. A search compares the codes, and then reads the few vectors that can be among the best from disk to compare them exactly. So the scores are exact, and the chance that a search misses a vector is below one in a million. Vectors for which there is no memory are read from disk for each search. The server loads nothing at its start, so the first search in a set takes longer. With all 4 cores, it took about 0.1 s for 50,000 vectors and 0.6 s for 340,000, or 3 s if the operating system had to read the files from disk.
