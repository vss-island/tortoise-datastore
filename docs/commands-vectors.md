# Commands for vectors

[Vector search](vectors.md) introduces these, and [Search by words](text-search.md) is about `VEC.SEARCH`.

Vectors are elements of a set. The name of an element is UTF-8 text, and its attributes are a JSON object. Sets have names of their own, apart from the keys, so `GET` and `DEL` don't work on them.

Where a command takes a vector, you can write it in two ways:

- `VALUES count number ...` has the numbers as text, after how many there are, such as `VALUES 3 0.1 0.9 0.2`.
- `FP32 bytes` has them as bytes: 4 for each number, as a 32-bit float in little-endian order. That is faster. [This example](vectors.md#store-and-search) shows how to make them in Python.

A vector has up to 32,768 numbers, which must be finite.

## Add and search

### VADD

```text
VADD set FP32 bytes | VALUES count number ... element [SETATTR json]
```

Adds a vector, or replaces the one that this element has. If there is no such set, this makes one that compares by cosine. All vectors in a set must have as many numbers as the first.

`SETATTR` sets the attributes. Without it, an element keeps those that it has.

**Answer:** true if the element is new, or false if its vector was replaced.

```sh
tortoise VADD facts VALUES 3 0.1 0.9 0.2 fact-1 SETATTR '{"status":"active","text":"Error E1042 means a full disk"}'
# true
tortoise VADD facts VALUES 3 0.8 0.1 0.3 fact-2
# true
```

### VSIM

```text
VSIM set ELE element | FP32 bytes | VALUES count number ...
     [WITHSCORES] [WITHATTRIBS] [COUNT count] [EPSILON distance] [FILTER expression]
```

Finds the vectors that are most similar to the one you pass, or with `ELE` to the one of an element.

| Option | Meaning |
| --- | --- |
| `WITHSCORES` | Also return how similar each is, see [Scores](vectors.md#scores) |
| `WITHATTRIBS` | Also return the attributes |
| `COUNT count` | How many at most, up to 1,000. 10 by default. |
| `EPSILON distance` | Leave out what is [further away](vectors.md#scores) than this |
| `FILTER expression` | Only elements with [matching attributes](vectors.md#filter-by-attributes) |

**Answer:** a list, best first, each with its `element`, and its `score` and `attributes` if you ask for them. Those with the same score are in the order of their names.

```sh
tortoise VSIM facts VALUES 3 0.2 0.8 0.1 WITHSCORES COUNT 5
# [{"element":"fact-1","score":0.9932985349643262},{"element":"fact-2","score":0.6889267105667973}]
tortoise VSIM facts ELE fact-2 FILTER '.status == "active"'
# [{"element":"fact-1"}]
```

### VEC.SEARCH

```text
VEC.SEARCH set TEXT attribute words
           [ELE element | FP32 bytes | VALUES count number ...]
           [WITHSCORES] [WITHATTRIBS] [COUNT count] [FILTER expression]
```

Finds elements whose attribute has some of the words. If you pass a vector too, it combines both searches. The options are those of `VSIM`.

**Answer:** as for `VSIM`, best first. [Search by words](text-search.md) explains the scores.

```sh
tortoise VEC.SEARCH facts TEXT text "what does E1042 mean"
# [{"element":"fact-1"}]
```

### VREM

```text
VREM set element
```

Removes an element. The set stays, even when it is empty.

**Answer:** true, or false if there was no such element.

## Attributes

### VSETATTR

```text
VSETATTR set element json
```

Replaces the attributes of an element. An empty text removes them.

**Answer:** true, or false if there is no such element.

```sh
tortoise VSETATTR facts fact-2 '{"status":"old"}'
# true
```

### VGETATTR

```text
VGETATTR set element
```

**Answer:** the attributes, or null if there are none.

```sh
tortoise VGETATTR facts fact-2
# {"status":"old"}
```

## Look into a set

### VEMB

```text
VEMB set element
```

**Answer:** the numbers of the vector, just as they were stored.

```sh
tortoise VEMB facts fact-1
# [0.1,0.9,0.2]
```

### VISMEMBER

```text
VISMEMBER set element
```

**Answer:** true or false.

### VRANGE

```text
VRANGE set start end [count]
```

Lists the names of elements in order, up to 1,000 at once.

| Start or end | Meaning |
| --- | --- |
| `-` and `+` | From the first, and to the last |
| `[name` | This name and what follows, or what is up to it |
| `(name` | The same, but without this name |

**Answer:** a list of names.

```sh
tortoise VRANGE facts - +
# ["fact-1","fact-2"]
tortoise VRANGE facts '(fact-1' + 100
# ["fact-2"]
```

### VCARD

```text
VCARD set
```

Counts the vectors. This goes through the whole set.

**Answer:** how many there are.

```sh
tortoise VCARD facts
# 2
```

### VDIM

```text
VDIM set
```

**Answer:** how many numbers each vector of the set has.

```sh
tortoise VDIM facts
# 3
```

### VINFO

```text
VINFO set
```

Describes a set. This goes through the whole set to count its vectors.

**Answer:** how the numbers are stored, how vectors are compared, how many numbers each has, and how many there are.

```sh
tortoise VINFO facts
# {"quant-type":"f32","distance-metric":"cosine","vector-dim":3,"size":2}
```

## Whole sets

### VEC.CREATE

```text
VEC.CREATE set numbers [DISTANCE COSINE | DOT | EUCLIDEAN]
```

Makes an empty set for vectors with that many numbers. You only need this for a set that doesn't compare by cosine, see [Scores](vectors.md#scores). The distance can't be changed later.

**Answer:** true, or false if there is such a set already. If there is one that is different, that is an error.

```sh
tortoise VEC.CREATE places 2 DISTANCE EUCLIDEAN
# true
```

### VEC.LIST

```text
VEC.LIST [START name] [LIMIT count]
```

**Answer:** [a page](commands.md#pages) of the `names` of the sets.

```sh
tortoise VEC.LIST
# {"next":null,"names":["facts","places"]}
```

### VEC.DROP

```text
VEC.DROP set
```

Deletes a set with all its vectors. The set disappears at once, and its vectors are then deleted in steps. If a merge brings the set back before the last step, or after a crash in between, the vectors that weren't deleted yet are in it again.

**Answer:** true, or false if there was no such set.

```sh
tortoise VEC.DROP places
# true
```
