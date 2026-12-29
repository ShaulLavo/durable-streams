import { expect, test } from 'bun:test'
import { createDurableStreams, pageBody } from '../bun'
import { producer, temporary } from './temp'

test('Bun and Rust share records, ordering, fork boundaries, expiry and retry state', async () => {
  using file = temporary()
  using db = file.open()
  let now = 0
  using streams = createDurableStreams(db, { now: () => now })
  const start = streams.create('/source', { contentType: 'application/json' })
  streams.append('/source', '[1,2]', { seq: '2', producer })
  const fork = streams.create('/branch', {
    fork: { from: '/source', offset: start.offset, subOffset: 1 },
    body: '9',
  })
  streams.create('/timed', { body: 'first', ttl: 5 })
  const run = Bun.spawn(
    [
      'sh',
      'scripts/with-rust.sh',
      'cargo',
      'run',
      '--locked',
      '--quiet',
      '--all-features',
      '--example',
      'handoff',
      '--',
      file.filename,
    ],
    { stderr: 'inherit' },
  )
  expect(await run.exited).toBe(0)
  using reader = file.open()
  using reopened = createDurableStreams(reader, { now: () => now })
  const source = reopened.read('/source')
  expect(source.closed).toBe(true)
  const text = new TextDecoder()
  expect(text.decode(pageBody(source))).toBe('[1,2,3,4]')
  const retry = reopened.append('/source', '[3,4]', {
    producer: { ...producer, seq: 1 },
    close: true,
  })
  expect(retry.duplicate).toBe(true)
  expect((await reopened.fetch(new Request('http://localhost/branch'))).status).toBe(410)
  expect(text.decode(pageBody(reopened.read('/branch', fork.offset)))).toBe('[5]')
  now = 7000
  expect(text.decode(pageBody(reopened.read('/timed')))).toBe('firstsecond')
}, 30000)
