# Durable Streams

Embed a Rust stream server in your application. Commit a domain change, its event, and the producer’s retry state in one SQLite transaction.

```rust
use durable_streams::server::{Request, Service};
use rusqlite::Connection;

let mut server = Service::new(Connection::open_in_memory()?)?;
let request = Request { method: "PUT", path: "/boards/42", url: "/boards/42", ..Request::default() };
let step = server.handle(&request, 0)?;
```

[Service](src/server/service.rs) manages SQLite. Use [Session](src/server/mod.rs) for a transaction you already own. Your HTTP adapter forwards the response or waits and resumes from the returned checkpoint. [Run the Axum example](examples/axum/src/main.rs) with `cargo run --locked -p streams-axum-example`.

The core builds without `std`. Binary plans also work without an allocator. See the [feature table and host guide](docs/embedding.md), [Elysia and Drizzle example](examples/notes.ts), [measurements](docs/performance.md), and [reference implementations](docs/references.md).

## Verify

Use Bun 1.5.0, Node 24 or newer, stable Rust with Clippy and rustfmt, and SQLite development libraries.

```sh
rustup target add thumbv7em-none-eabi
bun install --frozen-lockfile
bun run check
bun run conformance:rust
bun run conformance:elysia
```

Use a path dependency for this unpublished crate. The [crates.io binary](https://crates.io/crates/durable-streams) belongs to another project.
