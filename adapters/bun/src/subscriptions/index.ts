import type { Database } from 'bun:sqlite'
import { randomBytes, randomUUID } from 'node:crypto'
import { payload } from '../http'
import { StreamError, type StreamOptions } from '../model'
import { engine, unwrap, type Reply, type Delivery } from '../planner'
import { createStore, api } from '../store'
import { deliver, mount, type Webhooks } from './signing'

export type { Webhooks } from './signing'
export interface SubscriptionOptions extends Omit<StreamOptions, 'root'> {
  baseUrl: string
  webhooks?: Webhooks
  sweepMs?: number
  onError: (error: unknown) => void
}

function secret() {
  return randomBytes(32).toString('base64url')
}

class Rollback extends Error {
  constructor(readonly reply: Reply) {
    super('Control request rejected')
  }
}

function response(reply: Reply) {
  return new Response(reply.body.byteLength ? reply.body : null, {
    status: reply.status,
    headers: reply.headers,
  })
}

export function createSubscribedStreams(db: Database, options: SubscriptionOptions) {
  const root = mount(options.baseUrl, options.webhooks)
  const now = options.now ?? Date.now
  const store = createStore(db, { ...options, root: root.root })
  const streams = api(store)
  const { query, wake } = store
  db.transaction(() => db.exec(engine.subscriptionSchema())).immediate()

  const prepare = db.transaction((name: string, id: string) =>
    unwrap(engine.prepare(query, root, now(), name, id, secret())),
  )
  const settle = db.transaction((name: string, id: string, jitter?: number) =>
    unwrap(engine.settle(query, root, now(), name, id, jitter)),
  )
  async function send(name: string, id: string, job: Delivery) {
    try {
      const done = await deliver(options.webhooks, job, wake.signal)
      if (done && !wake.signal.aborted) settle.immediate(name, id)
    } catch (error) {
      if (wake.signal.aborted) return
      settle.immediate(name, id, Math.floor(Math.random() * 401))
      options.onError(error)
    }
  }

  function start(name: string) {
    try {
      reserve(name)
    } catch (error) {
      options.onError(error)
    }
  }
  function reserve(name: string) {
    const id = 'w_' + randomUUID()
    const job = prepare.immediate(name, id)
    if (!job) return
    if ('stream' in job) return wake.notify(job.stream)
    void send(name, id, job).catch(options.onError)
  }

  function tick() {
    if (wake.signal.aborted || db.inTransaction) return
    for (const name of unwrap(engine.due(query, root, now()))) start(name)
  }

  const timer = setInterval(() => {
    try {
      tick()
    } catch (error) {
      options.onError(error)
    }
  }, options.sweepMs ?? 250)
  timer.unref()

  const execute = db.transaction((request: Request, path: string, body: Uint8Array) => {
    const call = {
      method: request.method,
      path,
      authorization: request.headers.get('Authorization') ?? '',
      token: secret(),
    }
    const reply = engine.control(query, root, now(), call, body)
    if (reply.status >= 400) throw new Rollback(reply)
    return reply
  })
  async function fetch(request: Request) {
    const path = new URL(request.url).pathname
    const prefix = root.root + '__ds'
    if (path !== prefix && !path.startsWith(prefix + '/')) return streams.fetch(request)
    try {
      const body = await payload(request, 256 * 1024)
      if (wake.signal.aborted || db.inTransaction) return new Response(null, { status: 503 })
      tick()
      return response(execute.immediate(request, path, body))
    } catch (error) {
      if (error instanceof Rollback) return response(error.reply)
      if (error instanceof StreamError)
        return Response.json({ error: { code: error.message } }, { status: error.status })
      throw error
    }
  }

  function dispose() {
    clearInterval(timer)
    streams[Symbol.dispose]()
  }
  return { ...streams, fetch, tick, [Symbol.dispose]: dispose }
}
