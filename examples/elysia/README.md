# Elysia

Use Bun and Drizzle to save a note and its stream event in one SQLite transaction. The [app](src/app.ts) mounts the Fetch handler with body parsing disabled so Rust receives the original bytes.

## Run

Install the workspace dependencies from the repository root with `bun install --frozen-lockfile`. Then run the example from this directory.

```sh
bun start
```

This builds the native adapter and runs [src/main.ts](src/main.ts). The server prints a loopback URL and seeds one note in memory. From the repository root, `bun run example:elysia` does the same thing.

In another terminal, set `ORIGIN` to that URL.

```sh
curl "$ORIGIN/v1/stream/boards/42?offset=-1"
```

The response contains the edit to note 42. Stop the server with Ctrl+C. From the repository root, run `bun run conformance:elysia` to test the route with subscriptions enabled.
