import { Database } from 'bun:sqlite'
import { expect, test } from 'bun:test'
import { createNotes } from '../../../examples/elysia/src/app'
import { producer, request } from './fixtures/database'

test('a retried Drizzle edit cannot overwrite a later edit', async () => {
  using db = new Database(':memory:')
  db.exec("CREATE TABLE note(id INTEGER PRIMARY KEY,body TEXT); INSERT INTO note VALUES(1,'old')")
  using notes = createNotes(db)
  expect(() => notes.edit(9, 'discarded', producer)).toThrow('Missing note')
  const one = notes.edit(1, 'one', producer)
  notes.edit(1, 'two', { ...producer, seq: 1 })
  expect(notes.edit(1, 'one', producer).duplicate).toBe(true)
  expect(db.query('SELECT body FROM note').get()).toEqual({ body: 'two' })
  const page = await notes.app.fetch(request('?offset=' + one.offset))
  expect(await page.json()).toEqual([{ type: 'note.edited', id: 1, body: 'two' }])
})

test('Elysia passes raw JSON bytes and the final offset through the Fetch handler', async () => {
  using db = new Database(':memory:')
  using notes = createNotes(db)
  const raw = '{"large":9007199254740993}'
  const append = new Request(request(''), {
    method: 'POST',
    body: raw,
    headers: { 'Content-Type': 'application/json', 'Stream-Closed': 'true' },
  })
  const saved = await notes.app.fetch(append)
  expect(saved.status).toBe(204)
  const replay = await notes.app.fetch(request(''))
  expect(await replay.text()).toBe('[' + raw + ']')
  expect(replay.headers.get('Stream-Next-Offset')).toEqual(saved.headers.get('Stream-Next-Offset'))
  expect(replay.headers.get('Stream-Closed')).toBe('true')
})
