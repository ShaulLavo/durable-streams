import type { Producer } from './planner'

export type Body = Uint8Array | string

export interface AppendOptions {
  producer?: Producer
  seq?: string
  close?: boolean
  contentType?: string
}

export interface Fork {
  from: string
  offset?: string
  subOffset?: number
}

export interface CreateOptions {
  contentType?: string
  body?: Body
  close?: boolean
  ttl?: number
  expiresAt?: string
  fork?: Fork
}

export interface StreamOptions {
  maxBodyBytes?: number
  pageBytes?: number
  pageRecords?: number
  pollTimeoutMs?: number
  recheckMs?: number
  now?: () => number
}

export interface Head {
  id: number
  path: string
  mime: string
  earliest: number
  tail: number
  closed: number
  closedBy: string | null
  lastSeq: string | null
  ttl: number | null
  expires: number | null
  parent: number | null
  anchor: string | null
  sub: number
  inherited: number
  deleted: number
}

export interface EventRow {
  position: number
  body: Uint8Array
  batchEnd: number
}

export class StreamError extends Error {
  constructor(
    readonly status: number,
    message: string,
    readonly headers: Record<string, string> = {},
  ) {
    super(message)
    this.name = 'StreamError'
  }
}

export function invalid(message: string): never {
  throw new StreamError(400, message)
}

export function checkName(path: string) {
  if (!path.startsWith('/') || /[?#\0]/u.test(path)) invalid('Expected a URL pathname')
  return path
}

export function integer(value: number) {
  if (!Number.isSafeInteger(value) || value < 0) invalid('Expected a non-negative safe integer')
  return value
}

export function decimal(value: string) {
  if (!/^(?:0|[1-9]\d*)$/u.test(value)) invalid('Invalid decimal')
  return integer(Number(value))
}

export function mediaType(value: string) {
  const mime = value.split(';', 1)[0]?.trim().toLowerCase()
  if (!mime || !/^[\w!#$%&'*+.^`|~-]+\/[\w!#$%&'*+.^`|~-]+$/u.test(mime))
    invalid('Invalid media type')
  return mime
}

export function bytes(input: Body, limit: number) {
  const body = typeof input === 'string' ? new TextEncoder().encode(input) : input
  if (body.byteLength > limit) throw new StreamError(413, 'Payload too large')
  // A worker can mutate shared storage while the native planner borrows the bytes.
  return body.buffer instanceof SharedArrayBuffer ? new Uint8Array(body) : body
}
