import { transport } from './signing'
import type { Context, Confirmation } from './types'
import { DeliveryType, fail } from './types'

export function object(value: unknown): Record<string, unknown> {
  if (typeof value !== 'object' || !value || Array.isArray(value)) fail()
  return Object.fromEntries(Object.entries(value))
}

export function string(value: unknown) {
  if (typeof value !== 'string' || !value.length) fail()
  return value
}

function natural(value: unknown) {
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value <= 0) fail()
  return value
}

export function relative(value: unknown) {
  const path = string(value)
  const segments = path.split('/')
  if (segments[0] === '__ds' || /[?#\0\\]/u.test(path)) fail()
  if (segments.some((part) => !part || part === '.' || part === '..')) fail()
  return path
}

export function paths(value: unknown) {
  if (!Array.isArray(value)) fail()
  return [...new Set(value.map(relative))].toSorted()
}

function webhook(ctx: Context, value: unknown) {
  const { url } = object(value)
  if (typeof url !== 'string') fail()
  transport(ctx.webhooks, url)
  return new URL(url).href
}

export function configuration(ctx: Context, body: Record<string, unknown>) {
  const kind = body.type
  if (kind !== DeliveryType.pull && kind !== DeliveryType.webhook) fail()
  const pattern = body.pattern === undefined ? null : relative(body.pattern)
  const streams = paths(body.streams ?? [])
  if (!pattern && !streams.length) fail()
  const destination =
    kind === DeliveryType.webhook ? webhook(ctx, body.webhook) : relative(body.wake_stream)
  const lease = natural(body.lease_ttl_ms ?? 30000)
  if (lease > 2147483647) fail()
  const description = body.description ?? null
  if (description !== null && typeof description !== 'string') fail()
  return { kind, pattern, streams, destination, lease, description }
}

function ack(value: unknown) {
  const entry = object(value)
  return { stream: relative(entry.stream), offset: string(entry.offset) }
}

export function confirmation(input: Record<string, unknown>): Confirmation {
  const { wake_id, generation, done = false, acks = [] } = input
  if (typeof done !== 'boolean' || !Array.isArray(acks)) fail()
  return { wake_id: string(wake_id), generation: natural(generation), done, acks: acks.map(ack) }
}
