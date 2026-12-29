import type { AppendOptions, CreateOptions, Fork } from './model'
import { decimal, invalid } from './model'

export function headers(contentType?: string) {
  const result = new Headers({
    'Cache-Control': 'no-store',
    'X-Content-Type-Options': 'nosniff',
    'Cross-Origin-Resource-Policy': 'same-origin',
    'Content-Security-Policy': "default-src 'none'; sandbox",
  })
  if (contentType) result.set('Content-Type', contentType)
  return result
}

export function position(output: Headers, offset: string, closed: boolean) {
  output.set('Stream-Next-Offset', offset)
  if (closed) output.set('Stream-Closed', 'true')
  return output
}

function closed(h: Headers) {
  const value = h.get('Stream-Closed')?.toLowerCase()
  if (value !== undefined && value !== 'false' && value !== 'true') invalid('Invalid closure')
  return value === 'true'
}

function producer(h: Headers) {
  const id = h.get('Producer-Id')
  const epoch = h.get('Producer-Epoch')
  const seq = h.get('Producer-Seq')
  if (id === null && epoch === null && seq === null) return undefined
  if (!id || epoch === null || seq === null) invalid('Missing producer fields')
  return { id, epoch: decimal(epoch), seq: decimal(seq) }
}

export function appendHeaders(h: Headers, size: number): AppendOptions {
  const contentType = h.get('Content-Type') ?? undefined
  if (!contentType && size) invalid('Missing content type')
  return {
    contentType,
    producer: producer(h),
    seq: h.get('Stream-Seq') ?? undefined,
    close: closed(h),
  }
}

function fork(h: Headers): Fork | undefined {
  const from = h.get('Stream-Forked-From')
  const offset = h.get('Stream-Fork-Offset') ?? undefined
  const sub = h.get('Stream-Fork-Sub-Offset')
  if (from === null && offset === undefined && sub === null) return undefined
  if (!from) invalid('Missing fork source')
  return { from, offset, subOffset: sub === null ? undefined : decimal(sub) }
}

export function createHeaders(h: Headers, body: Uint8Array): CreateOptions {
  const ttl = h.get('Stream-TTL')
  return {
    contentType: h.get('Content-Type') ?? undefined,
    ttl: ttl === null ? undefined : decimal(ttl),
    expiresAt: h.get('Stream-Expires-At') ?? undefined,
    close: closed(h),
    fork: fork(h),
    body,
  }
}

export function cursor(previous: string | null) {
  const current = Math.floor(Date.now() / 1000)
  const before = Number(previous)
  if (!Number.isSafeInteger(before) || before < current) return String(current)
  return String(before + 1)
}

export const Method = Object.freeze({
  GET: 'GET',
  HEAD: 'HEAD',
  PUT: 'PUT',
  POST: 'POST',
  DELETE: 'DELETE',
  OPTIONS: 'OPTIONS',
})
