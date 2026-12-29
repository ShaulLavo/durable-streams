# Durable Streams

Embed a Rust stream server in your application. Commit a domain change, its event, and the producer’s retry state in one SQLite transaction.

```rust
use durable_streams::server::{Request, Service};
use rusqlite::Connection;

let mut server = Service::new(Connection::open_in_memory()?)?;
let request = Request { method: "PUT", path: "/boards/42", url: "/boards/42", ..Request::default() };
let step = server.handle(&request, 0)?;
```

[Service](src/server/service.rs) manages SQLite. Use [Session](src/server/mod.rs) for a transaction you already own. Your HTTP adapter forwards the response or waits and resumes from the returned checkpoint.

## Repository map

| Area     | Implementation                                                                                       | Tests                               |
| -------- | ---------------------------------------------------------------------------------------------------- | ----------------------------------- |
| Protocol | [Offsets, producers and plans](src/protocol)                                                         | [Protocol tests](tests/protocol)    |
| Storage  | [Memory, SQLite and shared SQL](src/storage)                                                         | [Storage tests](tests/storage)      |
| Server   | [HTTP](src/server/http), [streams](src/server/streams) and [subscriptions](src/server/subscriptions) | [Server tests](tests/server)        |
| Bun      | [Fetch adapter](adapters/bun/src) and [Node-API bridge](adapters/bun/native)                         | [Adapter tests](adapters/bun/tests) |

The core builds without `std`. Binary plans also work without an allocator. Read the [host guide](docs/embedding.md), [measurements](docs/performance.md) and [reference notes](docs/references.md).

## Examples

| Framework                 | Runtime          | Start from this directory                    |
| ------------------------- | ---------------- | -------------------------------------------- |
| [Axum](examples/axum)     | Rust             | `cargo run --locked -p streams-axum-example` |
| [Elysia](examples/elysia) | Bun with Drizzle | `bun run example:elysia`                     |

## Verify

Run `cargo test --locked --all-features` for the Rust crate alone. Target an area with `--test protocol`, `--test storage` or `--test server`.

For the full workspace, use Bun 1.5.0, Node 24 or newer, stable Rust with Clippy and rustfmt, and SQLite development libraries.

```sh
rustup target add thumbv7em-none-eabi
bun install --frozen-lockfile
bun run check
bun run conformance:rust
bun run conformance:elysia
```

Use a path dependency for this unpublished crate. The [crates.io binary](https://crates.io/crates/durable-streams) belongs to another project.
