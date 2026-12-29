import { cursor, headers } from './headers'
import type { Page } from './read'
import { pageBody } from './read'
import type { Store } from './store'

export interface Reader {
  store: Store
  path: string
  signal: AbortSignal
}

function advance(reader: Reader, previous: Page) {
  const { store, path, signal } = reader
  signal.throwIfAborted()
  store.ready()
  return store.resume(path, previous.next, previous.id)
}

export async function poll(reader: Reader, page: Page) {
  const { store, path, signal } = reader
  const deadline = performance.now() + store.timeout
  let next = page
  while (!next.closed && !next.rows.length) {
    const delay = Math.min(deadline - performance.now(), store.recheck)
    if (delay <= 0) break
    await store.wake.wait(path, delay, signal)
    next = advance(reader, next)
  }
  return next
}

function binary(type: string) {
  return type !== 'application/json' && !type.startsWith('text/')
}

function frame(page: Page, streamCursor: string) {
  const control = JSON.stringify({
    streamNextOffset: page.next,
    streamCursor: page.closed ? undefined : streamCursor,
    upToDate: page.upToDate || undefined,
    streamClosed: page.closed || undefined,
  })
  const checkpoint = `event: control\ndata:${control}\n\n`
  if (!page.rows.length) return checkpoint
  const body = pageBody(page)
  const data = binary(page.contentType)
    ? Buffer.from(body.buffer, body.byteOffset, body.byteLength).toString('base64')
    : new TextDecoder()
        .decode(body)
        .replaceAll(/^ /gmu, '  ')
        .replaceAll(/\r\n|\r|\n/gu, '\ndata:')
  return `event: data\ndata:${data}\n\n${checkpoint}`
}

async function nextFrame(reader: Reader, previous: Page) {
  const page = advance(reader, previous)
  if (page.rows.length || page.closed) return page
  return poll(reader, page)
}

function eventBody(reader: Reader, initial: Page, previous: string | null) {
  const cancelled = new AbortController()
  const signal = AbortSignal.any([reader.signal, cancelled.signal])
  const active = { ...reader, signal }
  const encoder = new TextEncoder()
  let page = initial
  let first = true
  let token = cursor(previous)
  async function pull(controller: ReadableStreamDefaultController<Uint8Array>) {
    if (!first) page = await nextFrame(active, page)
    if (signal.aborted) return controller.close()
    controller.enqueue(encoder.encode(frame(page, token)))
    if (page.closed) controller.close()
    token = cursor(token)
    first = false
  }
  return new ReadableStream<Uint8Array>(
    { pull, cancel: () => cancelled.abort() },
    { highWaterMark: 0 },
  )
}

export function events(reader: Reader, first: Page, previous: string | null) {
  const output = headers('text/event-stream')
  output.set('Cache-Control', 'no-cache, no-transform')
  output.set('X-Accel-Buffering', 'no')
  if (binary(first.contentType)) output.set('Stream-SSE-Data-Encoding', 'base64')
  return new Response(eventBody(reader, first, previous), { headers: output })
}
