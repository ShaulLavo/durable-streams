# Durable Streams

Use the pinned Bun release in package.json, Node 24 or newer, and stable Rust.
Run `bun install --frozen-lockfile` and `rustup target add thumbv7em-none-eabi`.
Run `bun run check` before pushing.

Keep the root library and its tests in Rust. Mirror the protocol, storage and server modules under `tests/`. Keep each runtime’s reusable adapter, native bridge, tests and tooling in `adapters/<runtime>/`. Each `examples/<framework>/` directory must contain its own runnable source, manifest and README. Import the adapter through its public package.

The pure Rust planner is heap-free without default features. The server uses alloc without std. No runtime, database, clock or socket belongs in a pure plan.
Use one synchronous connection for all changes in a transaction. Wakeups are hints. Always replay persisted positions.
Follow never-nester. Limit nesting to three levels, avoid nested ternaries and prefer guard clauses.

## Verification map

- Run `sh scripts/check.sh` for Rust features, examples, documentation and bare-metal builds.
- Run `bun run build && bun run test` for the native ABI, host transactions and protocol integration.
- Run `bun run conformance` for the full upstream suite on a disposable loopback server.
- Run `bun run conformance:elysia` for the framework route and `bun run conformance:rust` for the standalone Axum stream host.
- Run `bun run --cwd adapters/bun scripts/consumer.ts` for an isolated install of the actual package.
- Run `cargo bench --features json --bench plans` and `cargo bench --features server,sqlite --bench service` on an available benchmark host.
