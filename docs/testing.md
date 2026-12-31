# How Tortoise is tested

## Run the tests

```sh
cargo test
```

With a `redis-server` installed, this also compares Tortoise's answers with Redis, and with `python3`, it tests the Python client and the Python code in these pages.

Pull requests must also pass these checks:

```sh
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo deny check advisories sources  # Known vulnerabilities. Needs `cargo install cargo-deny`.
docker build -t tortoise . && scripts/test-container.sh tortoise
```

The [website](https://vss-island.github.io/tortoise-datastore/) is made from `docs` with [VitePress](https://vitepress.dev), and published when it changes on `main`. To see it while you write, with [Node.js](https://nodejs.org) 20 or newer:

```sh
cd site
npm ci
npm run dev
```

A new page needs a line in the menu, in `site/.vitepress/config.mjs`. The pages also have to read well on GitHub, so use plain Markdown. `cargo test` runs their Python code, and most of the `tortoise` commands, and compares the answers with the comments below them.

`tests/formats` has stores that earlier versions wrote, which every version must be able to read. If you change what is stored, follow [the rules for that](format.md#changing-the-format).

To measure what branches cost, run `cargo bench --bench branches`.

## Where the methods come from

The methods come from [how SQLite is tested](https://www.sqlite.org/testing.html). SQLite's own tests are mostly in SQL and use its C interface, so they can't be run against Tortoise. What can be copied is the way they look for trouble: make everything fail that can fail, at every point where it can, and check what is left.

## The levels

| Level | Where | What it shows |
| --- | --- | --- |
| Unit | `mod tests` in each source file | Each part does what it says, also at the limits of its sizes. |
| Engine | [lsm.rs](../src/datastore/lsm.rs), [anomalies.rs](../src/datastore/anomalies.rs), [fuzzing.rs](../src/fuzzing.rs) | The store keeps its promises when the disk fails, the power goes, or a file is damaged. |
| Server | the files in [tests](../tests) | The real server gives the right answers over the network, limits clients, and survives being killed. |
| Long runs | [tests/stress](../tests/stress/main.rs), `soak_anomalies`, [fuzz.sh](../scripts/fuzz.sh) | The same as above, for as long as you like, with other random choices each time. |

`cargo test` runs all of them, the last level only for a few seconds.

## SQLite's methods, and ours

| SQLite | Tortoise |
| --- | --- |
| I/O errors: fail the first disk operation, then the second, and so on, once or from then on | `survives_one_failure_anywhere` and `survives_a_disk_that_breaks_anywhere`. After each failure, the store must hold all that was confirmed, and all or nothing of the step that failed. |
| Full disk | `survives_a_disk_that_fills_up_anywhere`, and [full_disk.rs](../tests/full_disk.rs) with the real server |
| Power loss: replay the writes up to some point, and damage what wasn't synced | `survives_a_power_loss_anywhere`, on a [simulated disk](../src/datastore/disk/simulated.rs). It loses, keeps or tears each unsynced sector and each unsynced file name. |
| Compound failures | A second power loss while the store recovers from the first |
| Fuzzing, with the interesting inputs kept as tests | Five targets: `frames` and `requests` for the two protocols, `commands`, `log` and `table`. `cargo test` replays the inputs in [tests/fuzz](../tests/fuzz) and random changes of them. |
| Malformed files | The `log` and `table` fuzzers, and the tests in [wal.rs](../src/datastore/wal.rs) and [table.rs](../src/datastore/table.rs) that flip bits |
| Boundary values | [boundaries.rs](../tests/boundaries.rs), and unit tests around the size of a block |
| The same queries on other databases | [redis.rs](../tests/redis.rs) sends random commands to Tortoise and to a real Redis, and compares the answers |
| The same queries without optimizations | `no_shortcut_changes_what_the_store_holds` |
| Resource leaks | [leaks.rs](../tests/leaks.rs): files, threads and memory |
| Files of earlier versions | [formats.rs](../tests/formats.rs) |
| Coverage | `cargo llvm-cov`, see below |
| Mutation testing: plant a bug, and see whether a test notices | `cargo mutants`, see below |
| Regression tests | Each bug gets a test that fails without the fix. |
| Checklist for releases | [Below](#before-a-release) |

Not covered:

- **Running out of memory.** SQLite fails each allocation in turn. A Rust program is stopped when an allocation fails, which is the same as `kill -9`, and that is tested. The fuzzers limit memory instead, so that no input can ask for too much.
- **`tokens.json` on a failing disk.** The simulated disk is only under the storage engine.
- **Disks that lie.** If a disk says that data is safe when it isn't, or changes it later, the checksums show it, but nothing can bring it back.
- **Branch coverage of 100%.** SQLite has that. See below for where Tortoise is.

## When you change something

- **Disk operations in the engine** must go through `super::disk`, not `std::fs`. Otherwise the failure tests don't see them. Tests that only look at files can use `std::fs`.
- **A new kind of change** needs a step in `anomalies.rs` and one in `tests/stress`. The tests of copies in `follow.rs` and `anomalies.rs` run the same steps, so they cover it too.
- **A new command** needs a line in `tests/native.rs`, which sends the same commands in both protocols and compares the answers, and in `tests/redis.rs` if Redis has it too.
- **The protocol** is described in [protocol.md](protocol.md), and has to stay in step with the clients in Rust and Python.
- **A new shortcut**, which skips work that can't change the answer, needs to be switched off by `takes_shortcuts()`.
- **A fixed bug** needs a test that fails without the fix. If a fuzzer found it, put the input in `tests/fuzz`.

## Longer runs

```sh
scripts/fuzz.sh 600                                                                       # Each target for 10 minutes. Needs `cargo install cargo-fuzz`.
TORTOISE_SOAK_SECONDS=600 cargo test --release --lib soak_anomalies -- --ignored --nocapture
TORTOISE_STRESS_SECONDS=600 cargo test --release --test stress -- --nocapture
TORTOISE_NEED_REDIS=1 cargo test --test redis                                             # Fails if there is no redis-server, instead of doing nothing.
```

Each prints a seed, or keeps the input, so that a failure can be repeated.

To see which lines and branches no test reaches (needs `cargo install cargo-llvm-cov`):

```sh
RUSTC_BOOTSTRAP=1 cargo llvm-cov --branch --html
```

To plant bugs (needs `cargo install cargo-mutants`), usually only in what you changed, because each bug takes a build and a test run:

```sh
git diff main > /tmp/change.diff
cargo mutants --in-diff /tmp/change.diff
```

On 2026-12-28, tests reached 96% of the lines and 90% of the branches, and in the storage engine 97% to 99% of the lines of most files.

In the same days, 333 bugs were planted in the storage engine: in half of `wal.rs` and `tables.rs`, and in a quarter of most other files. The engine tests noticed 268. Three of the others mattered, and now have tests: two would have let a merge overwrite newer data, and one let `check` accept a log with a damaged end. Most of the rest change when work is done, or how much memory it takes, but not what the store holds. The ten in `page.rs` weren't tried against the server tests.

## Before a release

SQLite's developers go through a checklist before each release. This is ours. The [release checks](../.github/workflows/release-checks.yml) do the first four when started by hand, and measure the coverage for you to compare, on the tab "Actions" of the repository.

1. All tests pass in a release build, with a real Redis.
2. The stress test ran for at least an hour: once with the usual settings, once with `TORTOISE_RECENT_MEMORY_MB=1`.
3. `soak_anomalies` ran for at least an hour.
4. Each fuzzer ran for at least an hour.
5. Coverage hasn't gone down.
6. Bugs planted in the code that changed since the last release are noticed, or don't matter.
7. A store written by the last release opens. The last release either opens a store written by this one, or refuses it and leaves it unchanged. If the format changed, `tests/formats` has a store with the change.
8. Each bug fixed since the last release has a test.
9. A backup of a store of a realistic size can be made under load, checked, and started.
