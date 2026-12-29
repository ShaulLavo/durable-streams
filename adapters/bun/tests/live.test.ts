import { Database } from 'bun:sqlite'
import { expect, test } from 'bun:test'
import { createDurableStreams } from '../src'
import { board, request } from './fixtures/database'

test('a rolled-back change never becomes a live payload', async () => {
  using db = new Database(':memory:')
  using streams = createDurableStreams(db, { recheckMs: 20, pollTimeoutMs: 1000 })
  streams.create(board)
  const pending = streams.fetch(request('?offset=now&live=long-poll'))
  const rollback = db.transaction(() => {
    streams.append(board, 'discarded')
    throw new Error('abort')
  })
  expect(() => rollback()).toThrow('abort')
  await Bun.sleep(25)
  streams.append(board, 'committed')
  expect(await (await pending).text()).toBe('committed')
})

test('a waiting reader cannot switch to a replacement stream', async () => {
  using db = new Database(':memory:')
  using streams = createDurableStreams(db)
  streams.create(board)
  const pending = streams.fetch(request('?offset=now&live=long-poll'))
  streams.delete(board)
  streams.create(board, { body: 'new' })
  const response = await pending
  expect(response.status).toBe(410)
  expect(await response.text()).not.toContain('new')
})

test('cancel releases a pending SSE pull', async () => {
  using db = new Database(':memory:')
  using streams = createDurableStreams(db)
  streams.create(board)
  const response = await streams.fetch(request('?offset=now&live=sse'))
  const reader = response.body?.getReader()
  if (!reader) throw new Error('No SSE')
  expect((await reader.read()).done).toBe(false)
  const pull = reader.read()
  await reader.cancel()
  expect((await pull).done).toBe(true)
})
