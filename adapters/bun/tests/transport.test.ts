import { Database } from 'bun:sqlite'
import { expect, test } from 'bun:test'
import { createDurableStreams } from '../src'
import { board, request } from './fixtures/database'

test('request limits apply to streamed input with no Content-Length', async () => {
  using db = new Database(':memory:')
  using streams = createDurableStreams(db, { maxBodyBytes: 3 })
  const body = new ReadableStream({
    start(c) {
      c.enqueue(Uint8Array.of(1, 2))
      c.enqueue(Uint8Array.of(3, 4))
      c.close()
    },
  })
  const res = await streams.fetch(new Request(request(''), { method: 'PUT', body }))
  expect(res.status).toBe(413)
  expect(() => streams.read(board)).toThrow('Unknown stream')
})

test('a host using safeIntegers keeps its BigInt results after stream operations', () => {
  using db = new Database(':memory:', { safeIntegers: true })
  using streams = createDurableStreams(db)
  streams.create(board, { contentType: 'application/json' })
  const high = { id: 'safe', epoch: Number.MAX_SAFE_INTEGER, seq: 0 }
  streams.append(board, '[1,2]', { producer: high })
  expect(streams.append(board, '[1,2]', { producer: high }).duplicate).toBe(true)
  expect(streams.read(board).rows).toHaveLength(2)
  expect(db.query('SELECT 9007199254740993 AS n').get()).toEqual({ n: 9007199254740993n })
})

test('an HTTP mount confines both the destination and the source of a fork', async () => {
  using db = new Database(':memory:')
  using streams = createDurableStreams(db, { root: '/public/' })
  streams.create('/internal', { body: 'internal' })
  const res = await streams.fetch(
    new Request('http://localhost/public/copy', {
      method: 'PUT',
      headers: { 'Stream-Forked-From': '/internal' },
    }),
  )
  expect(res.status).toBe(404)
  expect(() => streams.read('/public/copy')).toThrow('Unknown stream')
})
