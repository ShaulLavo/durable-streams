# Embed a stream

Use a stream for ordered replay of committed changes. Keep the application database authoritative. The host owns transactions, permissions, clocks, network requests, and scheduling.

## Rust

For an HTTP server, enable `server` and `sqlite`. Pass your connection to [Service::new](../src/server/service.rs). Convert a request to the borrowed [Request](../src/server/http/mod.rs) type and call `service.handle(&request, unix_millis)`. Rust parses the protocol, runs the transaction and encodes the response.

- On `Step::Send`, forward the status, headers and bytes. A response with a follow checkpoint starts SSE. Keep sending its subsequent chunks until the next checkpoint is absent.
- On `Step::Wait`, release the connection. On a wakeup, timer or timeout, call `service.resume(path, checkpoint, unix_millis, timed_out)`. Drop the checkpoint when the client disconnects.
- Use `service.transaction` to write application rows and append events together. A host that already owns the transaction can pass it directly to [Session::new](../src/server/mod.rs).

[The Rust server tests](../tests/server) exercise all three paths without JavaScript.

Add a path dependency. The registry package with the same name is a separate server.

```toml
[dependencies]
durable-streams = { path = "../durable-streams", features = ["sqlite", "server"] }
rusqlite = "0.41.1"
```

Run `cargo test --locked --all-features --test storage board::` to verify the [note and event transaction](../tests/storage/board.rs). Call `sqlite::install` once during migration. Open the stream inside the same transaction that updates application rows. Use `sqlite::open_at` with a Unix timestamp in milliseconds for a stream with expiry.

| Features            | What the host gets                                                                                                   |
| ------------------- | -------------------------------------------------------------------------------------------------------------------- |
| No default features | Heap-free binary planning, offsets, ordering, retries and closure with no dependencies                               |
| Default `alloc`     | Owned pages, a synchronous store trait and a memory store, still without `std`                                       |
| `json`              | Borrowed JSON records, one-level batch flattening and JSON event framing using `alloc`                               |
| `sqlite`            | A host adapter for a borrowed rusqlite transaction. This feature requires `std` and SQLite                           |
| `server`            | HTTP decisions, replay, forks, expiry and SSE over a SQLite statement interface. Supports `no_std` with `alloc`.     |
| `subscriptions`     | Adds [subscription cursors, leases and retries](../src/server/subscriptions/mod.rs). Supports `no_std` with `alloc`. |

An asynchronous host can call `Head::plan_append` with the prior producer state. Persist all records and the metadata from a write plan atomically. Re-plan if another writer commits first. On reads, use `Head::plan_read` and load exactly the requested rows under a consistent snapshot. Keep the last delivered offset across reconnects.

### Run the standalone HTTP example

Run `cargo run --locked -p streams-axum-example` from the repository root. The [Axum adapter](../examples/axum/src/main.rs) prints a loopback URL. The example owns an in-memory database. It uses a watch channel and a periodic storage check to resume [live responses](../examples/axum/src/live.rs).

Run `bun run conformance:rust` to start a fresh instance, run the standard stream tests and stop it. The example omits the optional subscription routes. Both `bun run conformance` and `bun run conformance:elysia` include subscriptions. The web framework and Tokio belong to the separate example package.

## Bun

Run `bun run example:elysia` for the [Elysia and Drizzle example](../examples/elysia).

Run `bun run build` on the target platform. Use a path dependency on [the Bun adapter](../adapters/bun) or run `npm pack --ignore-scripts` from `adapters/bun` and install the resulting tarball. The package contains the current platform's native addon. Keep it external when bundling a server.

```ts
import { Database } from 'bun:sqlite'
import { createDurableStreams, type Producer } from '@shaulavo/durable-streams'

using db = new Database('app.sqlite')
db.exec('PRAGMA foreign_keys=ON')
db.exec('PRAGMA journal_mode=WAL')
db.exec('PRAGMA busy_timeout=5000')
using streams = createDurableStreams(db)
streams.create('/notes', { contentType: 'application/json' })
```

Mount `streams.fetch` on authorized routes. Elysia 2 accepts `.all('/v1/stream/*', { parse: 'none' }, ({ request }) => streams.fetch(request))`. Use the full URL pathname as the stream key in direct calls. Only expose methods the current principal may use. Check read access to the source of a fork and write access to its destination. Restrict subscription administration and pattern membership to the appropriate tenant.

Call `streams.append(path, body, { producer })` inside a synchronous transaction on the same Bun database. Use the same producer ID, epoch and sequence for a retry. Start a new producer epoch at sequence zero. A receipt is provisional until the outer transaction commits. Skip the application write on a duplicate. Throw on any failed application invariant to roll back both writes. See [the working example](../adapters/bun/examples/elysia/app.ts).

```ts
const save = db.transaction((id: number, text: string, producer: Producer) => {
  const receipt = streams.append('/notes', JSON.stringify({ id, text }), { producer })
  if (receipt.duplicate) return receipt
  const result = db.query('UPDATE note SET body = ? WHERE id = ?').run(text, id)
  if (result.changes !== 1) throw new Error('Unknown note')
  return receipt
})
```

Read with `streams.read('/notes', offset)`. Use `page.body` for the whole encoded page or `page.rows` for individual records. Rows are views into that page's buffer. Retaining one view keeps the buffer alive. Copy a record with `.slice()` if it must outlive a large page.

A local wakeup tells readers to recheck SQLite. Each waiting reader also checks storage periodically, so it can recover after a process exits or another writer commits. A reader at `now` resolves its starting point once. A live connection stays bound to its original stream ID. Dispose the adapter before closing the database.

## Storage and limits

Both adapters use [one schema](../src/storage/sql/schema.sql). Offsets are ordered boundaries within one stream. Use the returned offset as an opaque token. `Stream-Seq` ordering applies across the entire stream. Producer counters apply per producer and per stream. Each JSON array element occupies a position. A producer sequence covers the entire append.

The default request limit is 16 MiB. Pages stop after 512 records or 1 MiB of record data. A single larger record stays intact. Change these limits with `maxBodyBytes`, `pageRecords` and `pageBytes`. Long polls wait up to 15 seconds and recheck every second by default. Set the host's idle timeout above the polling timeout.

Forks reference immutable ancestor ranges. A partial binary boundary copies only the partial record. A deleted source remains until its last child disappears. Run `streams.collect(limit)` periodically to reclaim expired streams. An expired offset returns HTTP 410. Load a fresh application snapshot and resume from its matching offset.

## Optional subscriptions

Import `createSubscribedStreams` from `@shaulavo/durable-streams/subscriptions`. Supply the same database, the canonical absolute `baseUrl` for the stream root, and an `onError` callback. This entry point adds the reserved `__ds` routes and a periodic dispatcher. Use `tick()` to process pending work immediately.

Create a JSON wake stream before registering a pull-wake worker. A webhook deployment supplies an Ed25519 private key through `webhooks.key` and a map of exact HTTPS destinations to trusted delivery functions. Keep the key stable across restarts. Publish previous public keys through `webhooks.previous` during rotation. Configure the host transport to restrict network destinations and redirects. Only enable `allowLocalDevelopment` in isolated local tests.

A lease covers a single wake generation. Acknowledgements stop at the snapshot issued to that worker. An expired or released lease fences stale callbacks. Delivery can repeat, so make external effects idempotent.
