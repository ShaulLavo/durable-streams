import { Database } from 'bun:sqlite'
import { expect, test } from 'bun:test'
import { drizzle } from 'drizzle-orm/bun-sqlite'
import { integer, sqliteTable, text } from 'drizzle-orm/sqlite-core'
import { createDurableStreams, type DurableStreams } from '../src'
import { board, event, producer, request, temporary } from './fixtures/database'

const notes = sqliteTable('note', { id: integer().primaryKey(), body: text().notNull() })

function prepare(db: Database) {
  db.exec(
    "CREATE TABLE note(id INTEGER PRIMARY KEY, body TEXT NOT NULL); INSERT INTO note VALUES (42,'original')",
  )
  const streams = createDurableStreams(db)
  streams.create(board, { contentType: 'application/json' })
  return streams
}

function note(db: Database) {
  return db.query<{ body: string }, []>('SELECT body FROM note WHERE id=42').get()?.body
}

test('a real Drizzle transaction hides both changes until commit and rolls back the producer', () => {
  using file = temporary()
  using db = file.open()
  using other = file.open()
  using streams = prepare(db)
  using observer = createDurableStreams(other)
  const orm = drizzle({ client: db })
  function edit(abort: boolean) {
    return orm.transaction((tx) => {
      tx.update(notes).set({ body: 'committed' }).run()
      const receipt = streams.append(board, event, { producer })
      expect(receipt.duplicate).toBe(false)
      expect(note(db)).toBe('committed')
      expect(note(other)).toBe('original')
      expect(observer.read(board).rows).toHaveLength(0)
      if (abort) throw new Error('undo')
      return receipt
    })
  }
  expect(() => edit(true)).toThrow('undo')
  expect(note(db)).toBe('original')
  expect(streams.read(board).rows).toHaveLength(0)
  const saved = edit(false)
  expect(observer.read(board).next).toBe(saved.offset)
  expect(note(other)).toBe('committed')
  expect(observer.read(board).rows).toHaveLength(1)
})

test('a mid-batch SQLite failure rolls back the entire batch even when the host catches it', () => {
  using db = new Database(':memory:')
  using streams = prepare(db)
  db.exec(`CREATE TRIGGER fail_second BEFORE INSERT ON ds_record WHEN NEW.position=2
    BEGIN SELECT RAISE(ABORT, 'quota'); END`)
  db.transaction(() => {
    expect(() => streams.append(board, '[1,2]', { producer, close: true })).toThrow('quota')
    db.exec("UPDATE note SET body='independent'")
  }).immediate()
  expect(note(db)).toBe('independent')
  expect(streams.read(board).rows).toHaveLength(0)
  expect(streams.append(board, '1', { producer }).duplicate).toBe(false)
})

async function commitDuringRead(filename: string, observer: DurableStreams) {
  const writer = Bun.spawn([process.execPath, 'tests/fixtures/writer.ts', filename], {
    stdin: 'pipe',
    stdout: 'pipe',
    stderr: 'inherit',
  })
  try {
    const ready = await writer.stdout.getReader().read()
    expect(ready.value?.[0]).toBe(1)
    const pending = observer.fetch(request('?live=long-poll&offset=now'))
    await writer.stdin.write(Uint8Array.of(1))
    await writer.stdin.end()
    expect(await writer.exited).toBe(0)
    return await pending
  } finally {
    if (writer.exitCode === null) writer.kill()
    await writer.exited
  }
}

test('restart before notification replays the commit once, including after a lost acknowledgement', async () => {
  using file = temporary()
  using reader = file.open()
  using initialized = prepare(reader)
  expect(initialized.read(board).rows).toHaveLength(0)
  using observer = createDurableStreams(reader, { recheckMs: 20, pollTimeoutMs: 4000 })
  const response = await commitDuringRead(file.filename, observer)
  expect(await response.text()).toBe('[' + event + ']')
  using db = file.open()
  using streams = createDurableStreams(db)
  expect(note(db)).toBe('committed')
  const retry = streams.append(board, event, { producer })
  expect(retry.duplicate).toBe(true)
  expect(response.headers.get('Stream-Next-Offset')).toBe(retry.offset)
  expect(streams.read(board).rows).toHaveLength(1)
}, 30_000)

test('a failure in the second insert group rolls back the first 64 rows and the closing receipt', () => {
  using db = new Database(':memory:')
  using streams = prepare(db)
  db.exec(`CREATE TRIGGER quota BEFORE INSERT ON ds_record WHEN NEW.position=65
    BEGIN SELECT RAISE(ABORT, 'full disk'); END`)
  const data = JSON.stringify(Array.from({ length: 130 }, (_, index) => index))
  expect(() => streams.append(board, data, { producer, close: true })).toThrow('full disk')
  expect(db.query('SELECT count(*) AS n FROM ds_record').get()).toEqual({ n: 0 })
  expect(streams.read(board).closed).toBe(false)
  db.exec('DROP TRIGGER quota')
  expect(streams.append(board, data, { producer, close: true }).duplicate).toBe(false)
  const saved = streams.read(board)
  expect(saved.rows).toHaveLength(130)
  expect(new TextDecoder().decode(saved.body)).toBe(data)
})
