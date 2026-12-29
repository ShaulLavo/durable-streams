import { routes } from '../examples/notes'
import { fileURLToPath } from 'node:url'
import { Database } from 'bun:sqlite'
import { generateKeyPairSync } from 'node:crypto'
import { createSubscribedStreams } from '../bun/subscriptions'

using db = new Database(':memory:')
const server = Bun.serve({
  port: 0,
  hostname: '127.0.0.1',
  idleTimeout: 40,
  fetch(request: Request): Promise<Response> {
    return Promise.resolve(app.fetch(request))
  },
  error(error) {
    if (error.name !== 'AbortError') process.stderr.write(String(error.stack) + '\n')
    return new Response(null, { status: 500 })
  },
})

const background: unknown[] = []
using streams = createSubscribedStreams(db, {
  baseUrl: new URL('/v1/stream/', server.url).href,
  pollTimeoutMs: 2500,
  sweepMs: 25,
  webhooks: { key: generateKeyPairSync('ed25519').privateKey, allowLocalDevelopment: true },
  onError: (error) => background.push(error),
})

const app = process.argv.includes('--elysia') ? routes(streams) : streams

try {
  const child = Bun.spawn(
    [
      'node',
      fileURLToPath(new URL('vitest.mjs', import.meta.resolve('vitest/package.json'))),
      'run',
      'scripts/official.test.ts',
      '--reporter=verbose',
    ],
    {
      env: { ...process.env, CONFORMANCE_TEST_URL: server.url.origin, NO_COLOR: '1' },
      stdout: 'inherit',
      stderr: 'inherit',
    },
  )
  process.exitCode = await child.exited
  if (background.length) throw new AggregateError(background, 'Unhandled background failures')
} finally {
  await server.stop(true)
}
