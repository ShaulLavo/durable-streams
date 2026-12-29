import { stream } from '@durable-streams/client'
import { Database } from 'bun:sqlite'
import { expect, test } from 'bun:test'
import { createDurableStreams } from '../src'
import { board } from './fixtures/database'

test('official client catches up over multiple pages then receives a live close', async () => {
  using db = new Database(':memory:')
  using streams = createDurableStreams(db, { pageRecords: 1 })
  const first = streams.create(board, { contentType: 'application/json', body: '{"n":1}' })
  const second = streams.append(board, '{"n":2}')
  const reads: [string | null, string | null][] = []
  const server = Bun.serve({
    hostname: '127.0.0.1',
    port: 0,
    fetch(request) {
      const query = new URL(request.url).searchParams
      const live = query.get('live')
      reads.push([query.get('offset'), live])
      const result = streams.fetch(request)
      if (live === 'sse') streams.append(board, '[{"n":3,"body":"שלום"},{"n":4}]', { close: true })
      return result
    },
  })
  try {
    const response = await stream({
      url: new URL(board, server.url).href,
      offset: '-1',
      live: 'sse',
      signal: AbortSignal.timeout(4000),
    })
    const items: unknown[] = []
    response.subscribeJson((batch) => {
      items.push(...batch.items)
    })
    await response.closed
    expect(reads).toEqual([
      ['-1', null],
      [first.offset, null],
      [second.offset, 'sse'],
    ])
    expect(items).toEqual([{ n: 1 }, { n: 2 }, { n: 3, body: 'שלום' }, { n: 4 }])
    expect(response.offset).toBe(streams.read(board, 'now').next)
    expect(response.streamClosed).toBe(true)
  } finally {
    await server.stop(true)
  }
})
