import { Method, appendHeaders, createHeaders, cursor, headers, position } from './headers'
import { events, poll } from './live'
import { invalid, StreamError } from './model'
import type { Page } from './read'
import { pageBody } from './read'
import type { Store } from './store'
import { wireOffset } from './planner'

function metadata(store: Store, path: string) {
  const head = store.metadata(path)
  const output = position(headers(head.mime), wireOffset(head.tail), Boolean(head.closed))
  if (head.ttl !== null) output.set('Stream-TTL', String(head.ttl))
  if (head.ttl === null && head.expires !== null)
    output.set('Stream-Expires-At', new Date(head.expires).toISOString())
  return new Response(null, { headers: output })
}

function write(store: Store, path: string, request: Request, body: Uint8Array) {
  store.ready()
  if (request.method === Method.PUT) {
    const result = store.create(path, createHeaders(request.headers, body))
    const output = position(headers(result.contentType), result.offset, result.closed)
    if (result.created) output.set('Location', request.url)
    return new Response(null, { status: result.created ? 201 : 200, headers: output })
  }
  const options = appendHeaders(request.headers, body.byteLength)
  const result = store.append(path, body, options)
  const output = position(headers(), result.offset, result.closed)
  if (options.producer) {
    output.set('Producer-Epoch', String(options.producer.epoch))
    output.set('Producer-Seq', String(result.producerSeq))
  }
  const status = body.byteLength && options.producer && !result.duplicate ? 200 : 204
  return new Response(null, { status, headers: output })
}

export async function payload(request: Request, limit: number) {
  if (!request.body) return new Uint8Array()
  const tooLarge = new StreamError(413, 'Payload too large')
  if (Number(request.headers.get('Content-Length')) > limit) throw tooLarge
  const parts: Uint8Array[] = []
  let length = 0
  for await (const chunk of request.body) {
    length += chunk.byteLength
    if (length > limit) throw tooLarge
    parts.push(chunk)
  }
  if (parts.length === 1 && parts[0]) return parts[0]
  return Buffer.concat(parts, length)
}

function caching(output: Headers, page: Page, request: Request) {
  const tag = `"${page.id}-${page.after}-${page.next}-${Number(page.closed)}"`
  output.set('ETag', tag)
  output.set('Cache-Control', 'private, no-cache')
  const match = request.headers.get('If-None-Match')
  return match
    ?.split(',')
    .some((value) => value.trim().replace(/^W\//u, '') === tag || value.trim() === '*')
}

function parameters(params: URLSearchParams) {
  const live = params.get('live')
  const offset = params.get('offset')
  if (live !== null && live !== 'sse' && live !== 'long-poll') invalid('Unknown live mode')
  if ((live && !offset) || params.getAll('offset').length > 1) invalid('Expected one offset')
  if (params.getAll('live').length > 1) invalid('Expected one live mode')
  return { live, offset, previous: params.get('cursor') }
}

function response(request: Request, result: Page, query: ReturnType<typeof parameters>) {
  const { live, offset, previous } = query
  const output = position(headers(result.contentType), result.next, result.closed)
  if (result.upToDate) output.set('Stream-Up-To-Date', 'true')
  if (live) output.set('Stream-Cursor', cursor(previous))
  if (live && !result.rows.length) return new Response(null, { status: 204, headers: output })
  if (offset !== 'now' && caching(output, result, request))
    return new Response(null, { status: 304, headers: output })
  return new Response(pageBody(result), { headers: output })
}

async function get(store: Store, request: Request, url: URL) {
  const { pathname: path, searchParams: params } = url
  const query = parameters(params)
  const { live, offset, previous } = query
  const page = store.read(path, offset ?? '-1')
  const reader = { store, path, signal: request.signal }
  if (live === 'sse') return events(reader, page, previous)
  const result = live ? await poll(reader, page) : page
  return response(request, result, query)
}

function preflight() {
  const output = headers()
  output.set('Access-Control-Allow-Methods', 'GET, HEAD, PUT, POST, DELETE, OPTIONS')
  output.set(
    'Access-Control-Allow-Headers',
    [
      'Content-Type',
      'If-None-Match',
      'Stream-Seq',
      'Stream-TTL',
      'Stream-Expires-At',
      'Stream-Closed',
      'Stream-Forked-From',
      'Stream-Fork-Offset',
      'Stream-Fork-Sub-Offset',
      'Producer-Id',
      'Producer-Epoch',
      'Producer-Seq',
    ].join(', '),
  )
  return new Response(null, { status: 204, headers: output })
}

async function dispatch(store: Store, request: Request) {
  store.ready()
  const url = new URL(request.url)
  const path = url.pathname
  switch (request.method) {
    case Method.PUT:
    case Method.POST:
      return write(store, path, request, await payload(request, store.max))
    case Method.OPTIONS:
      return preflight()
    case Method.HEAD:
      return metadata(store, path)
    case Method.GET:
      return get(store, request, url)
    case Method.DELETE: {
      store.delete(path)
      return new Response(null, { status: 204, headers: headers() })
    }
    default:
      throw new StreamError(405, 'Method not allowed', {
        Allow: 'GET, HEAD, PUT, POST, DELETE, OPTIONS',
      })
  }
}

export async function handle(store: Store, request: Request) {
  try {
    return await dispatch(store, request)
  } catch (error) {
    if (!(error instanceof StreamError)) throw error
    const output = headers('text/plain')
    for (const [key, value] of Object.entries(error.headers)) output.set(key, value)
    return new Response(request.method === Method.HEAD ? null : error.message, {
      status: error.status,
      headers: output,
    })
  }
}
