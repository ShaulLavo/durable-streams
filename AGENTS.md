# Durable Streams

Use the pinned Bun release in package.json, Node 24 or newer, and stable Rust.
Run `bun install --frozen-lockfile` and `rustup target add thumbv7em-none-eabi`.
Run `bun run check` before pushing.

The core is safe Rust with alloc and no std. No runtime, database, clock or socket belongs in a pure plan.
Use one synchronous connection for all changes in a transaction. Wakeups are hints. Always replay persisted positions.
Follow never-nester. Limit nesting to three levels, avoid nested ternaries and prefer guard clauses.

## Verification map

- Run `sh check.sh` for Rust features, examples, documentation and bare-metal builds.
- Run `bun run build && bun run test` for the native ABI, host transactions and protocol integration.
- Run `bun run conformance` for the full upstream suite on a disposable loopback server.
- Run `bun run conformance:elysia` for the framework route and `bun run conformance:rust` for the standalone Axum stream host.
- Run `bun scripts/consumer.ts` for an isolated install of the actual package.
- Run `cargo bench --features json --bench plans` on an available benchmark host.
