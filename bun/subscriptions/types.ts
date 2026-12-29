import type { Database } from 'bun:sqlite'
import type { KeyObject } from 'node:crypto'
import type { DurableStreams, StreamOptions } from '../index'

export interface Webhooks {
  key: KeyObject
  previous?: readonly KeyObject[]
  destinations?: ReadonlyMap<string, (request: Request) => Promise<Response>>
  allowLocalDevelopment?: boolean
}

export interface SubscriptionOptions extends StreamOptions {
  baseUrl: string
  webhooks?: Webhooks
  sweepMs?: number
  onError: (error: unknown) => void
}

export interface Context {
  db: Database
  streams: DurableStreams
  root: string
  base: string
  now: () => number
  webhooks?: Webhooks
  signal: AbortSignal
  onError: (error: unknown) => void
}

export interface Subscription {
  id: number
  name: string
  kind: (typeof DeliveryType)[keyof typeof DeliveryType]
  pattern: string | null
  destination: string
  lease: number
  description: string | null
  created: number
  config: string
  generation: number
  wake: string | null
  digest: string | null
  holder: string | null
  until: number | null
  watermark: number
  attempts: number
  retry: number
  removed: number
}

export interface Link {
  path: string
  explicit: number
  acked: number
  tail: number
  through: number | null
}

export interface Ack {
  stream: string
  offset: string
}
export interface Confirmation {
  wake_id: string
  generation: number
  done: boolean
  acks: Ack[]
}

export class ControlError extends Error {
  constructor(
    readonly status: number,
    readonly code: string,
    readonly data: Record<string, unknown> = {},
  ) {
    super(code)
  }
}

export function fail(code = 'INVALID_REQUEST', status = 400): never {
  throw new ControlError(status, code)
}

export const DeliveryType = Object.freeze({ pull: 'pull-wake', webhook: 'webhook' })
