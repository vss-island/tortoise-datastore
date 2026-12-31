# Disk and memory

## Disk space

**Compression.** Data files are compressed with LZ4, a block of about 4 KB at a time, where that saves at least an eighth. In our test, small JSON values took up 39% less space. Embeddings, images and other data that hardly gets smaller are stored as they are. `tortoise_uncompressed_bytes` and `tortoise_data_file_bytes` in the [metrics](monitoring.md) show how much is saved.

**Deleted data.** Deleting keys or overwriting them with much smaller values frees their space in the background, once that is worth rewriting the older files for, which is at about a quarter of their size. Until then the old values stay on disk. They also stay as long as a branch still has them, so delete branches that you no longer need, or let them [expire](branches.md#let-branches-expire).

**Room for merging.** Merging data files needs room for the new file until the old ones are deleted, at times for nearly all data again. If the disk doesn't have that much left, Tortoise stops the merge in time, leaves the files as they are, and logs a warning. It tries again later. Everything still works, but reads get slower the more files there are, and old values stay on disk.

## Large stores

We filled a store with 2 billion small rows, with keys of 15 characters and values of 11, on a machine with 4 cores and 15 GB of memory.

| | 1 billion rows | 2 billion rows |
| --- | --- | --- |
| Disk | 22 GB | 45 GB |
| Memory between merges | 2.3 GB | 4.4 GB |
| Reading single random keys, with 16 clients | 34,000 a second | 32,000 a second |
| Starting | 1.7 seconds | 3 seconds |

Writing went at about 200,000 to 400,000 rows a second all the way, in commands of 1,000 rows from 4 clients. Slower times were while other programs ran on the same machine.

Plan memory by the number of keys: about 2 GB for each billion, besides the memory that the settings above allow. It is for the filters and block lists of the data files, which are always in memory. While files are merged, the new file needs memory of its own, so we saw up to 7 GB. The disk had 60 GB, too little for a copy of all data, so the largest files weren't merged at the end.
