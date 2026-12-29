import { Database } from 'bun:sqlite'
import { expect, test } from 'bun:test'
import { createDurableStreams, pageBody } from '../bun'
import { board, producer, request } from './temp'

test('byte budgets stop between records, preserve raw JSON and never skip a position', () => {
  using db = new Database(':memory:')
  using streams = createDurableStreams(db, { pageBytes: 4 })
  streams.create(board, {
    contentType: 'application/json',
    body: ' [ 9007199254740993, [1], true ] ',
    close: true,
  })
  const first = streams.read(board)
  const second = streams.read(board, first.next)
  const third = streams.read(board, second.next)
  const bodies = [first, second, third].map((page) => new TextDecoder().decode(pageBody(page)))
  expect(bodies).toEqual(['[9007199254740993]', '[[1]]', '[true]'])
  expect(first.closed || second.closed).toBe(false)
  expect(third.closed && third.upToDate).toBe(true)
})

test('a fork references frozen ranges and copies only a partial binary record', () => {
  using db = new Database(':memory:')
  using streams = createDurableStreams(db, { pageRecords: 2 })
  const anchor = streams.create(board, { body: 'abc' })
  streams.append(board, 'def')
  streams.create('/a', { fork: { from: board, offset: anchor.offset, subOffset: 2 }, body: '!' })
  streams.create('/b', { fork: { from: '/a' } })
  streams.append(board, 'ignored')
  const count = () => db.query<{ n: number }, []>('SELECT count(*) AS n FROM ds_record').get()?.n
  expect(count()).toBe(5)
  streams.delete(board)
  streams.delete('/a')
  const part = streams.read('/b')
  expect(new TextDecoder().decode(pageBody(part))).toBe('abcde')
  expect(new TextDecoder().decode(pageBody(streams.read('/b', part.next)))).toBe('!')
  streams.delete('/b')
  expect(count()).toBe(0)
})

test('logical expiry, retained parent and final garbage collection use the supplied clock', async () => {
  using db = new Database(':memory:')
  let now = 0
  using streams = createDurableStreams(db, { now: () => now })
  streams.create(board, { ttl: 5, body: 'old' })
  streams.create('/child', { ttl: 7, fork: { from: board } })
  now = 5000
  expect(streams.collect()).toBe(1)
  expect((await streams.fetch(request(''))).status).toBe(410)
  expect(() => streams.create(board)).toThrow()
  now = 7000
  expect(streams.collect()).toBe(1)
  expect(streams.create(board).created).toBe(true)
  expect(streams.read(board).rows).toHaveLength(0)
})

test('producer retries win over Stream-Seq, and rejected ordering leaves the producer untouched', () => {
  using db = new Database(':memory:')
  using streams = createDurableStreams(db)
  streams.create(board)
  const next = { ...producer, seq: 1 }
  streams.append(board, 'one', { producer, seq: '2' })
  expect(streams.append(board, 'one', { producer, seq: '2' }).duplicate).toBe(true)
  expect(() => streams.append(board, 'rejected', { producer: next, seq: '10' })).toThrow('increase')
  expect(streams.append(board, 'two', { producer: next, seq: '3' }).duplicate).toBe(false)
  expect(streams.read(board).rows).toHaveLength(2)
})

test('stream identities change cache validators even at identical offsets', async () => {
  using db = new Database(':memory:')
  using streams = createDurableStreams(db)
  streams.create(board, { body: 'old' })
  const tag = (await streams.fetch(request(''))).headers.get('ETag')
  if (!tag) throw new Error('Missing ETag')
  streams.delete(board)
  streams.create(board, { body: 'new' })
  const res = await streams.fetch(new Request(request(''), { headers: { 'If-None-Match': tag } }))
  expect(res.status).toBe(200)
  expect(await res.text()).toBe('new')
})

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
