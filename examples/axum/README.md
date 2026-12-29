# Axum

Pass HTTP requests to the embedded Rust service. The [entry point](src/main.rs) owns the listener and the [live reader](src/live.rs) handles backpressure and wakeups. Rust’s [stream server](../../src/server) owns the protocol and SQLite transactions.

## Run

From the repository root, run `cargo run --locked -p streams-axum-example`. The server prints a loopback URL and starts with an empty in-memory database.

In another terminal, set `ORIGIN` to that URL.

```sh
curl -i -X PUT "$ORIGIN/v1/stream/boards/42" -H 'Content-Type: application/json' -d '{"id":42}'
curl "$ORIGIN/v1/stream/boards/42?offset=-1"
```

The response contains `[{"id":42}]`. Stop the server with Ctrl+C. Run `bun run conformance:rust` to test the standalone stream routes.
