# Durable Streams

Commit an application change and its replayable event in the same SQLite transaction. Embed the [Rust crate](src/lib.rs) or mount the [Bun Fetch handler](bun/index.ts) in your server.

```ts
const db = new Database('app.sqlite')
using streams = createDurableStreams(db)
streams.create('/notes', { contentType: 'application/json' })

const save = db.transaction((text: string, producer: Producer) => {
  const event = JSON.stringify({ id: 42, text })
  const receipt = streams.append('/notes', event, { producer })
  if (!receipt.duplicate) db.query('UPDATE note SET body = ? WHERE id = 42').run(text)
  return receipt
})
```

Run `cargo run --locked -p streams-axum-example` to start the [standalone Rust HTTP host](examples/axum/src/main.rs) on a temporary loopback port.

See the [complete Elysia and Drizzle example](examples/notes.ts) and [Rust example](examples/board.rs). Use this unpublished crate by path. The [crates.io binary](https://crates.io/crates/durable-streams) belongs to another project.

## Check a fresh checkout

Install Bun 1.5.0, Node 24 or newer, stable Rust with Clippy and rustfmt, and SQLite development libraries.

```sh
rustup target add thumbv7em-none-eabi
bun install --frozen-lockfile
bun run check
```

Read the [host guide](docs/embedding.md) and [pinned references](docs/references.md).
