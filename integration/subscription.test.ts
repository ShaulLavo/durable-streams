import { Database } from 'bun:sqlite'
import { expect, test } from 'bun:test'
import { generateKeyPairSync } from 'node:crypto'
import { createSubscribedStreams } from '../bun/subscriptions'
import { temporary } from './temp'

const baseUrl = 'https://example.org/log/'
const inbox = '/log/wake'
const topic = '/log/events/team'
const address = '__ds/subscriptions/edits'
const configuration = {
  type: 'pull-wake',
  pattern: 'events/**',
  wake_stream: 'wake',
  lease_ttl_ms: 1000,
}

function control(path: string, body: unknown, token?: string, method = 'POST') {
  const headers = new Headers({ 'Content-Type': 'application/json' })
  if (token) headers.set('Authorization', 'Bearer ' + token)
  return new Request(new URL(address + path, baseUrl).href, {
    method,
    headers,
    body: JSON.stringify(body),
  })
}

function harness(db: Database) {
  const errors: unknown[] = []
  let now = 0
  const server = createSubscribedStreams(db, {
    baseUrl,
    now: () => now,
    onError: (e) => errors.push(e),
    sweepMs: 60_000,
  })
  server.create(inbox, { contentType: 'application/json' })
  return {
    server,
    errors,
    advance: () => {
      now += 1001
    },
    [Symbol.dispose]: () => server[Symbol.dispose](),
  }
}

async function claim(server: ReturnType<typeof createSubscribedStreams>) {
  const response = await server.fetch(control('/claim', { worker: 'worker' }))
  expect(response.status).toBe(200)
  const result: unknown = await response.json()
  if (
    !result ||
    typeof result !== 'object' ||
    !('token' in result) ||
    typeof result.token !== 'string'
  )
    throw new Error('Missing claim token')
  if (!('generation' in result) || typeof result.generation !== 'number' || !('wake_id' in result))
    throw new Error('Missing generation')
  return { token: result.token, wake_id: result.wake_id, generation: result.generation }
}

test('backfill begins at current tails, acknowledgements stop at the wake snapshot', async () => {
  using db = new Database(':memory:')
  using h = harness(db)
  const { server } = h
  server.create(topic, { body: 'history' })
  expect((await server.fetch(control('', configuration, undefined, 'PUT'))).status).toBe(201)
  server.tick()
  expect(server.read(inbox).rows).toHaveLength(0)
  const one = server.append(topic, 'new')
  const lease = await claim(server)
  const two = server.append(topic, 'later')
  const ack = (offset: string) =>
    control(
      '/ack',
      { ...lease, acks: [{ stream: 'events/team', offset }], done: true },
      lease.token,
    )
  expect((await server.fetch(ack(two.offset))).status).toBe(400)
  const result = await server.fetch(ack(one.offset))
  expect(await result.json()).toEqual({ ok: true, next_wake: true })
  const second = await claim(server)
  expect(second.generation).toBeGreaterThan(lease.generation)
  expect((await server.fetch(ack(one.offset))).status).toBe(409)
  expect(h.errors).toEqual([])
})

test('expired leases are fenced after restart and unfinished work is woken again', async () => {
  using file = temporary()
  using db = file.open()
  using original = harness(db)
  await original.server.fetch(control('', configuration, undefined, 'PUT'))
  original.server.create(topic, { body: 'work' })
  const old = await claim(original.server)
  original.server[Symbol.dispose]()
  using second = file.open()
  using resumed = harness(second)
  resumed.advance()
  const next = await claim(resumed.server)
  expect(next.generation).toBeGreaterThan(old.generation)
  expect((await resumed.server.fetch(control('/release', old, old.token))).status).toBe(409)
  expect((await resumed.server.fetch(control('/release', next, old.token))).status).toBe(401)
  expect(resumed.server.read(inbox).rows).toHaveLength(2)
})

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
  const registration = { type: 'webhook', pattern: 'events/*', webhook: { url } }
  expect((await first.fetch(control('', registration, undefined, 'PUT'))).status).toBe(201)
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
  using h = harness(db)
  const { server } = h
  server.create('/log/next', { contentType: 'application/json' })
  await server.fetch(control('', configuration, undefined, 'PUT'))
  const registration = new Request(baseUrl + '__ds/subscriptions/second', {
    method: 'PUT',
    body: JSON.stringify({ ...configuration, wake_stream: 'next' }),
  })
  expect((await server.fetch(registration)).status).toBe(201)
  server.append(inbox, '', { close: true })
  server.create(topic, { body: 'work' })
  server.tick()
  expect(h.errors).toHaveLength(1)
  expect(server.read('/log/next').rows).toHaveLength(1)
})
