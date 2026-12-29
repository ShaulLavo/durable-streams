import type { Database } from 'bun:sqlite'
import { eq } from 'drizzle-orm'
import { drizzle } from 'drizzle-orm/bun-sqlite'
import { integer, sqliteTable, text } from 'drizzle-orm/sqlite-core'
import { Elysia } from 'elysia'
import { createDurableStreams, type DurableStreams, type Producer } from '@shaulavo/durable-streams'

const notes = sqliteTable('note', { id: integer().primaryKey(), body: text().notNull() })
const board = '/v1/stream/boards/42'

export function routes(streams: Pick<DurableStreams, 'fetch'>) {
  return new Elysia().all('/v1/stream/*', { parse: 'none' }, ({ request }) =>
    streams.fetch(request),
  )
}

export function createNotes(sqlite: Database) {
  const db = drizzle({ client: sqlite })
  const streams = createDurableStreams(sqlite)
  streams.create(board, { contentType: 'application/json' })

  function edit(id: number, body: string, producer: Producer) {
    const event = JSON.stringify({ type: 'note.edited', id, body })
    return db.transaction(
      (tx) => {
        const saved = streams.append(board, event, { producer })
        if (saved.duplicate) return saved
        const result = tx.update(notes).set({ body }).where(eq(notes.id, id)).run()
        if (result.changes !== 1) throw new Error('Missing note')
        return saved
      },
      { behavior: 'immediate' },
    )
  }

  return { edit, app: routes(streams), [Symbol.dispose]: streams[Symbol.dispose] }
}
