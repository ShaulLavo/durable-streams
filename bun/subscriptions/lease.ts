import { randomBytes, timingSafeEqual } from 'node:crypto'
import { wireOffset } from '../planner'
import { links, snapshot } from './links'
import { digest } from './signing'
import type { Ack, Confirmation, Context, Link, Subscription } from './types'
import { ControlError, fail } from './types'

export function acquire(ctx: Context, sub: Subscription, worker: string) {
  if (sub.holder) {
    throw new ControlError(409, 'ALREADY_CLAIMED', {
      current_holder: sub.holder,
      generation: sub.generation,
    })
  }
  if (!sub.wake) fail('NO_PENDING_WAKE', 409)
  const token = randomBytes(32).toString('base64url')
  ctx.db
    .query('UPDATE ds_subscription SET holder=?,digest=?,until=? WHERE id=?')
    .run(worker, digest(token), ctx.now() + sub.lease, sub.id)
  return {
    wake_id: sub.wake,
    generation: sub.generation,
    streams: snapshot(ctx, sub),
    token,
    lease_ttl_ms: sub.lease,
  }
}

function authorize(ctx: Context, sub: Subscription, input: Confirmation, auth: string | null) {
  if (!sub.wake || sub.wake !== input.wake_id || sub.generation !== input.generation)
    fail('FENCED', 409)
  if (sub.until === null || sub.until <= ctx.now() || !sub.digest) fail('FENCED', 409)
  if (!auth?.startsWith('Bearer ')) fail('UNAUTHORIZED', 401)
  const expected = Buffer.from(sub.digest)
  const actual = Buffer.from(digest(auth.slice(7)))
  if (!timingSafeEqual(actual, expected)) fail('UNAUTHORIZED', 401)
}

function ackOne(ctx: Context, sub: Subscription, link: Link | undefined, ack: Ack) {
  if (!link || link.through === null) fail('FENCED', 409)
  const position = Number.parseInt(ack.offset, 16)
  if (!Number.isSafeInteger(position) || position < 0 || wireOffset(position) !== ack.offset)
    fail('INVALID_OFFSET')
  if (position < link.acked || position > link.through) fail('INVALID_OFFSET')
  ctx.db
    .query('UPDATE ds_link SET acked=? WHERE subscription=? AND path=?')
    .run(position, sub.id, link.path)
  link.acked = position
}

function release(ctx: Context, sub: Subscription) {
  ctx.db
    .query(`UPDATE ds_subscription SET wake=NULL,digest=NULL,holder=NULL,until=NULL,attempts=0,retry=0
    WHERE id=?`)
    .run(sub.id)
}

export function confirm(
  ctx: Context,
  sub: Subscription,
  input: Confirmation,
  auth: string | null,
  releaseOnly = false,
) {
  authorize(ctx, sub, input, auth)
  if (releaseOnly) return release(ctx, sub)
  const rows = links(ctx, sub)
  const byPath = new Map(rows.map((row) => [row.path, row]))
  for (const ack of input.acks) ackOne(ctx, sub, byPath.get(ack.stream), ack)
  if (input.done) release(ctx, sub)
  if (!input.done)
    ctx.db.query('UPDATE ds_subscription SET until=? WHERE id=?').run(ctx.now() + sub.lease, sub.id)
  return { ok: true, next_wake: input.done && rows.some((row) => row.acked < row.tail) }
}
