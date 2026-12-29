export interface Producer {
  id: string
  epoch: number
  seq: number
}
export interface Receipt {
  offset: string
  closed: boolean
  duplicate: boolean
  producerSeq?: number
}
export interface Page {
  id: number
  contentType: string
  after: number
  readonly body: Uint8Array
  readonly rows: Uint8Array[]
  next: string
  upToDate: boolean
  closed: boolean
}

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
  root?: string
  now?: () => number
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

function invalid(message: string): never {
  throw new StreamError(400, message)
}

export function integer(value: number) {
  if (!Number.isSafeInteger(value) || value < 0) invalid('Expected a non-negative safe integer')
  return value
}

export function bytes(input: Body, limit: number) {
  const body = typeof input === 'string' ? new TextEncoder().encode(input) : input
  if (body.byteLength > limit) throw new StreamError(413, 'Payload too large')
  // A worker can mutate shared storage while the native planner borrows the bytes.
  return body.buffer instanceof SharedArrayBuffer ? new Uint8Array(body) : body
}
