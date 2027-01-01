# Search by words

Vectors find what has a similar meaning, but are bad at names, numbers and error codes. Words find exactly those, but miss what is said differently. `VEC.SEARCH` can use both at once, which is also called hybrid search.

## Search by words and a vector together

Put the text into an attribute of the element:

```sh
tortoise VADD facts VALUES 3 0.1 0.9 0.2 fact-1 SETATTR '{"text":"The deploy fails with E1042 if the disk is full"}'
# true
tortoise VADD facts VALUES 3 0.2 0.9 0.1 fact-2 SETATTR '{"text":"Deploys run at noon"}'
# true
```

Then pass the question twice: as words, with the name of the attribute, and as a vector:

```sh
tortoise VEC.SEARCH facts TEXT text "what does E1042 mean" VALUES 3 0.2 0.8 0.1 COUNT 5
# [{"element":"fact-1"},{"element":"fact-2"}]
```

`fact-2` has the closer vector, but only `fact-1` has the error code, so it comes first.

## Search by words alone

Leave out the vector:

```sh
tortoise VEC.SEARCH facts TEXT text "E1042"
# [{"element":"fact-1"}]
```

An element needs only one of the words to be found.

## What counts as a word

- Words are letters and digits without anything between them. Upper and lower case are the same.
- Each Chinese or Japanese character is a word.
- Other forms of a word are different words, so `deploy` doesn't find `deployed`. The vector makes up for that.
- The attribute must hold a text or a list of texts. Elements without it are only found by their vector.
- You can search for up to 256 different words.

Filters and branches work as in [vector search](vectors.md). With a filter, only the elements that it lets through count when it comes to how rare a word is.

## Scores

| Search | Score |
| --- | --- |
| Words alone | [BM25](https://en.wikipedia.org/wiki/Okapi_BM25): rare words count more than frequent ones, and a word counts more in a short text. Above 0, and higher is better. |
| Both together | Each search ranks the elements by itself, and an element gets $1 / (60 + \text{rank})$ points from each. So those that both find come first. This is called reciprocal rank fusion. From each search, the best 100 count, or four times `COUNT` if that is more. |

$$\text{RRF}(d) = \sum_{r \in \{\text{vec},\,\text{text}\}} \frac{1}{60 + \text{rank}_r(d)}$$

## Speed and memory

You don't have to set up anything, and writes don't get slower. The first search in an attribute counts the words of all texts, and keeps that in memory for the next ones.

With 100,000 texts of about 40 words, on a machine with 4 cores:

| Search | Time |
| --- | --- |
| By vectors alone | 3 ms |
| By words alone | 6 ms |
| By both | 11 ms |
| By words, without room in memory for them | 27 ms |

The words took up 23 MB. They can have up to a quarter of [`TORTOISE_VECTOR_MEMORY_MB`](settings.md).
