# Changes

Tortoise follows [semantic versioning](https://semver.org). From 1.0 on, a new major version is needed to change or remove a command, and every version reads the stores of all earlier ones.

No version has been released yet. The first section is what 1.0.0 will have.

To release a version, go through [the checklist](docs/testing.md#before-a-release). Then set the version in `Cargo.toml`, write its section here, merge that, and push a tag with the same version, such as `v1.0.0`. GitHub then tests it, and publishes the image and the release with the text of that section.

## 1.0.0

The first release.

- **A protocol of its own**, with a command line tool and clients for Python and Rust. Each request names its branch, several commands can take effect together, and errors tell whether anything was changed.
- **Redis clients** work too, on the same port.
- **Branches:** thousands of cheap branches, each with its own view of the data. Compare, merge, refresh or drop them, or let them expire. A merge can combine the fields of JSON values, resolve conflicts one by one, show first what it would change, and be refused if the parent has news.
- **Indexes:** find keys by a field of their JSON values, in every branch, without declaring anything first. Stored indexes make that fast right after a start too.
- **Vectors:** sets of vectors, searched by similarity and by their attributes, also in branches. Compared by cosine, dot product or Euclidean distance. A search can combine vectors with words.
- **Hear about changes:** a client can wait until keys of its branch change, and go on from where it was if the connection breaks.
- **Safe updates:** change a key only if it still has the version that you read, or several keys at once.
- **Durability:** a write is confirmed only once it is on disk. Checksums find damage in the log and in data files.
- **Operations:** backups of a running server that only store what is new, access tokens for single branches, TLS, health checks and metrics.
- **A live copy:** a second server can follow the first one, answer reads, and take over.
- **Settled format:** later versions read the stores of this one.
