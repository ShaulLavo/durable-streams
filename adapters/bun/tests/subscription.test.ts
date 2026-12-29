import { Database } from 'bun:sqlite'
import { expect, test } from 'bun:test'
import { generateKeyPairSync } from 'node:crypto'
import { createSubscribedStreams } from '../src/subscriptions'
import { temporary } from './fixtures/database'

const baseUrl = 'https://example.org/log/'
const inbox = '/log/wake'
const topic = '/log/events/team'
const configuration = {
  type: 'pull-wake',
  pattern: 'events/**',
  wake_stream: 'wake',
  lease_ttl_ms: 1000,
}

function registration(body: unknown, id = 'edits') {
  const url = new URL('__ds/subscriptions/' + id, baseUrl)
  return new Request(url.href, {
    method: 'PUT',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
  })
}

test('failed delivery persists its retry deadline across restart', async () => {
  using file = temporary()
  using db = file.open()
  let now = 0
  const url = 'https://worker.example/hook'
  let attempts = 0
  const failed = Promise.withResolvers<void>()
  const destinations = new Map([
    [
      url,
      async () => {
        attempts++
        return new Response(null, { status: 503 })
      },
    ],
  ])
  const key = generateKeyPairSync('ed25519').privateKey
  const options = {
    baseUrl,
    now: () => now,
    sweepMs: 60000,
    webhooks: { key, destinations },
    onError: () => failed.resolve(),
  }
  using first = createSubscribedStreams(db, options)
  const config = { type: 'webhook', pattern: 'events/*', webhook: { url } }
  expect((await first.fetch(registration(config))).status).toBe(201)
  first.create(topic, { body: 'message' })
  first.tick()
  await failed.promise
  first[Symbol.dispose]()
  using other = file.open()
  using restarted = createSubscribedStreams(other, options)
  restarted.tick()
  expect(attempts).toBe(1)
  now = 1201
  restarted.tick()
  expect(attempts).toBe(2)
})

test('a closed wake stream cannot prevent another subscription from making progress', async () => {
  using db = new Database(':memory:')
  const errors: unknown[] = []
  using server = createSubscribedStreams(db, {
    baseUrl,
    sweepMs: 60000,
    onError: (e) => errors.push(e),
  })
  server.create(inbox, { contentType: 'application/json' })
  server.create('/log/next', { contentType: 'application/json' })
  await server.fetch(registration(configuration))
  const second = registration({ ...configuration, wake_stream: 'next' }, 'second')
  expect((await server.fetch(second)).status).toBe(201)
  server.append(inbox, '', { close: true })
  server.create(topic, { body: 'work' })
  server.tick()
  expect(errors).toHaveLength(1)
  expect(server.read('/log/next').rows).toHaveLength(1)
})
