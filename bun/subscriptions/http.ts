import { Method, headers } from '../headers'
import { payload } from '../http'
import { StreamError } from '../model'
import { confirmation, object, paths, relative, string } from './input'
import { acquire, confirm } from './lease'
import { exclude, include } from './links'
import { details, register, unregister } from './manage'
import { subscription } from './schema'
import { keyset } from './signing'
import type { Context } from './types'
import { DeliveryType, ControlError, fail } from './types'

function json(data: unknown, status = 200) {
  return Response.json(data, { status, headers: headers('application/json') })
}

function empty() {
  return new Response(null, { status: 204, headers: headers() })
}

function segment(value: string) {
  try {
    return decodeURIComponent(value)
  } catch {
    fail()
  }
}

function readJson(input: Uint8Array) {
  try {
    return object(JSON.parse(new TextDecoder('utf-8', { fatal: true }).decode(input)))
  } catch {
    fail()
  }
}

interface Call {
  name: string
  action?: string
  path?: string
  method: string
  auth: string | null
  body: Record<string, unknown>
}

function configure(ctx: Context, { name, method, body }: Call) {
  if (method === Method.PUT) {
    const result = register(ctx, name, body)
    return json(result.body, result.status)
  }
  const sub = subscription(ctx, name)
  if (method === Method.GET) return json(details(ctx, sub))
  if (method !== Method.DELETE) fail('METHOD_NOT_ALLOWED', 405)
  unregister(ctx, sub)
  return empty()
}

function membership(ctx: Context, { name, method, path, body }: Call) {
  const sub = subscription(ctx, name)
  if (method === Method.DELETE && path) {
    exclude(ctx, sub, relative(segment(path)))
    return empty()
  }
  if (method !== Method.POST || path !== undefined) fail('METHOD_NOT_ALLOWED', 405)
  const add = paths(body.streams)
  if (sub.kind === DeliveryType.pull && add.includes(sub.destination)) fail('WAKE_CYCLE')
  include(ctx, sub, add)
  return empty()
}

function execute(ctx: Context, call: Call) {
  const { name, method, action, body, auth, path } = call
  if (!action && path === undefined) return configure(ctx, call)
  if (action === 'streams') return membership(ctx, call)
  if (method !== Method.POST || path !== undefined) fail('NOT_FOUND', 404)
  const sub = subscription(ctx, name)
  if (sub.kind === DeliveryType.pull && action === 'claim')
    return json(acquire(ctx, sub, string(body.worker)))
  const allowed =
    sub.kind === DeliveryType.webhook
      ? action === 'callback'
      : action === 'ack' || action === 'release'
  if (!allowed) fail('NOT_FOUND', 404)
  const result = confirm(ctx, sub, confirmation(body), auth, action === 'release')
  return result ? json(result) : empty()
}

async function route(ctx: Context, request: Request, routePath: string, tick: () => void) {
  const { method } = request
  if (routePath === 'jwks.json' && method === Method.GET)
    return Response.json(keyset(ctx.webhooks), { headers: headers('application/jwk-set+json') })
  const [resource, id, action, path, ...extra] = routePath.split('/')
  if (resource !== 'subscriptions' || !id || extra.length) fail('NOT_FOUND', 404)
  const body = request.body ? readJson(await payload(request, 256 * 1024)) : {}
  if (ctx.db.inTransaction || ctx.signal.aborted) fail('UNAVAILABLE', 503)
  const call = {
    name: segment(id),
    action,
    path,
    method,
    auth: request.headers.get('authorization'),
    body,
  }
  tick()
  const run = ctx.db.transaction(() => execute(ctx, call))
  return method === Method.GET ? run.deferred() : run.immediate()
}

export async function control(ctx: Context, request: Request, path: string, tick: () => void) {
  try {
    return await route(ctx, request, path, tick)
  } catch (error) {
    if (error instanceof ControlError)
      return json({ error: { code: error.code, ...error.data } }, error.status)
    if (error instanceof StreamError) return json({ error: { code: error.message } }, error.status)
    throw error
  }
}
