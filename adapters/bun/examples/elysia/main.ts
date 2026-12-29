import { Database } from 'bun:sqlite'
import { createNotes } from './app'

const sqlite = new Database(':memory:')
sqlite.exec(
  "CREATE TABLE note(id INTEGER PRIMARY KEY, body TEXT NOT NULL); INSERT INTO note VALUES(42, '')",
)
const notes = createNotes(sqlite)
notes.edit(42, 'Hello from Elysia', { id: 'seed', epoch: 0, seq: 0 })

const server = Bun.serve({
  hostname: '127.0.0.1',
  port: 0,
  idleTimeout: 40,
  fetch: (request) => notes.app.fetch(request),
})
process.stdout.write(server.url.origin + '\n')
