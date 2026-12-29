import type { Database } from 'bun:sqlite'
import { createDurableStreams } from '../index'
import { dispatcher } from './dispatch'
import { control } from './http'
import { installSubscriptions } from './schema'
import { keyset } from './signing'
import type { Context, SubscriptionOptions } from './types'

export type { SubscriptionOptions, Webhooks } from './types'

function context(db: Database, options: SubscriptionOptions, signal: AbortSignal): Context {
  const url = new URL(options.baseUrl)
  if (url.username || url.password || url.search || url.hash)
    throw new TypeError('Invalid stream root')
  if (!url.pathname.endsWith('/')) url.pathname += '/'
  if (options.webhooks && options.webhooks.key.type !== 'private')
    throw new TypeError('Expected a signing key')
  keyset(options.webhooks)
  const streams = createDurableStreams(db, { ...options, root: url.pathname })
  installSubscriptions(db)
  return {
    db,
    streams,
    signal,
    webhooks: options.webhooks,
    root: url.pathname,
    base: url.href,
    now: options.now ?? Date.now,
    onError: options.onError,
  }
}

export function createSubscribedStreams(db: Database, options: SubscriptionOptions) {
  const stop = new AbortController()
  const ctx = context(db, options, stop.signal)
  const tick = dispatcher(ctx)
  const poll = () => {
    try {
      tick()
    } catch (error) {
      ctx.onError(error)
    }
  }
  const timer = setInterval(poll, options.sweepMs ?? 250)
  timer.unref()
  function fetch(request: Request) {
    const { pathname } = new URL(request.url)
    if (!pathname.startsWith(ctx.root)) return Promise.resolve(new Response(null, { status: 404 }))
    const relative = pathname.slice(ctx.root.length)
    if (relative === '__ds' || relative.startsWith('__ds/'))
      return control(ctx, request, relative.slice(5), tick)
    return ctx.streams.fetch(request)
  }
  function dispose() {
    stop.abort()
    clearInterval(timer)
    ctx.streams[Symbol.dispose]()
  }
  return { ...ctx.streams, fetch, tick, [Symbol.dispose]: dispose }
}
