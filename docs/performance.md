# Performance and size

The Rust server calls SQLite directly. The Bun adapter pays for calls across Node-API so the stream can participate in an existing Bun or Drizzle transaction.

## Workload

Each measurement uses 20,000 small JSON objects in an in-memory SQLite database. A single append commits its own transaction. The batch test commits 100 records at a time. Replay pages contain at most 512 records and include encoding the result. The benchmarks verify the final record count.

These results exclude network latency, disk flushes, application writes, authentication and subscriber fan-out. Measure those on the production workload before setting a capacity target.

## Observed runs

The Linux host was an Intel Core i7-14700K running Rust 1.100.1 and Bun 1.5.0. Other jobs shared the machine. Each benchmark stayed pinned to one CPU. Compare changes within the same run series.

| Operation         | Native Rust, median elapsed time per record, 9 runs | Bun, median CPU time per record, 7 runs |
| ----------------- | --------------------------------------------------: | --------------------------------------: |
| Append and commit |                                             4.77 µs |                                 6.13 µs |
| Batch of 100      |                                             0.56 µs |                                 1.08 µs |
| Replay and encode |                                             0.17 µs |                                 0.38 µs |

In a separate nine-run series, the median pure binary append plan took 9 ns. That operation borrows its input and makes no database calls. The single-record JSON plan took 69 ns.

### Paired changes

The Linux runner alternated the order of the two builds on the same CPU. Entries are median process CPU times from seven samples per build. The three pairs ran at different times.

| Change in the Bun integration                 |   Before |   After |
| --------------------------------------------- | -------: | ------: |
| Single-statement ordinary append              | 11.81 µs | 7.10 µs |
| Shared page buffer and grouped JSON replay    |  1.28 µs | 0.39 µs |
| Grouped inserts, per record in a batch of 100 |  1.78 µs | 1.08 µs |

The earlier TypeScript implementation took 5.36 µs for an ordinary append in the first paired series. Moving the protocol into Rust improved portability and left a measurable cost for the Bun SQLite callback.

### Footprint

The stripped release addon with subscriptions enabled measured 704,560 bytes on macOS ARM64 and 815,168 bytes on Linux x86-64. This is the native file alone. Bun and SQLite are supplied by the host.

The default Rust library has zero normal Cargo dependencies. The featureless binary planner also builds with no heap allocator. The server and subscription features require `alloc` and build for `thumbv7em-none-eabi`. The optional rusqlite driver, web frameworks and Node-API adapter use `std`.

## Reproduce

```sh
cargo bench --locked --features json --bench plans
cargo bench --locked --features server,sqlite --bench service
bun run --cwd adapters/bun bench
wc -c adapters/bun/dist/planner.node
cargo tree --locked -p durable-streams --edges normal
```

The release profile uses full LTO, one codegen unit and symbol stripping. A mixed profile kept speed optimization for the protocol and parser and used size optimization for other dependencies. In the initial profile comparison it cut the Linux addon from 506,552 to 468,024 bytes. The HTTP and subscription logic moved into the addon afterward, so those two sizes describe the earlier planner only.
