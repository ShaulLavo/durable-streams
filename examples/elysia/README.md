# Elysia

Use Bun and Drizzle to save a note and its stream event in one SQLite transaction. The [app](../../adapters/bun/examples/elysia/app.ts) mounts the Fetch handler with body parsing disabled so Rust receives the original bytes.

## Run

From the repository root, run `bun install --frozen-lockfile` and `bun run example:elysia`. The [entry point](../../adapters/bun/examples/elysia/main.ts) prints a loopback URL and seeds one note in memory.

In another terminal, set `ORIGIN` to that URL.

```sh
curl "$ORIGIN/v1/stream/boards/42?offset=-1"
```

The response contains the edit to note 42. Stop the server with Ctrl+C. Run `bun run conformance:elysia` to test the route with subscriptions enabled.
