# Bun adapter

Mount the [Rust server](../../src/server) with a Fetch handler, or append to a stream inside a synchronous Bun or Drizzle transaction. The adapter uses the application’s existing SQLite connection.

From the repository root, install with `bun install --frozen-lockfile` and run `bun run build`. Run `bun run --cwd adapters/bun check` for the adapter tests, upstream conformance suite and isolated package install.

| Directory                          | Responsibility                                                       |
| ---------------------------------- | -------------------------------------------------------------------- |
| [src](src)                         | Bun package, Fetch streams and optional webhook delivery             |
| [native](native)                   | Node-API conversions for the Rust engine                             |
| [tests](tests)                     | Bun and Drizzle integration tests with [fixtures](tests/fixtures)    |
| [scripts](scripts)                 | Packaging, benchmarks and [conformance runners](scripts/conformance) |
| [examples/elysia](examples/elysia) | [Runnable Elysia example](../../examples/elysia)                     |

Read the [host guide](../../docs/embedding.md) for the transaction and retry rules.
