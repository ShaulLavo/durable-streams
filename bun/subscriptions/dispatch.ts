import { randomUUID } from 'node:crypto'
import { acquire, confirm } from './lease'
import { discover, links } from './links'
import { subscription } from './schema'
import { signedRequest, transport } from './signing'
import type { Context, Subscription } from './types'
import { DeliveryType, ControlError } from './types'

function due(ctx: Context) {
  return ctx.db
    .query<{ name: string }, [string, number]>(`
    SELECT s.name FROM ds_subscription s WHERE s.root=?1 AND s.removed=0 AND (
      s.watermark < (SELECT max(id) FROM ds_log)
      OR s.until<=?2
      OR (s.wake IS NULL AND s.retry<=?2 AND EXISTS (
        SELECT 1 FROM ds_link m JOIN ds_log l ON l.id=m.log
        WHERE m.subscription=s.id AND l.deleted=0 AND (l.expires IS NULL OR l.expires>?2) AND m.acked<l.tail
      ))
    )`)
    .all(ctx.root, ctx.now())
}

function refreshed(ctx: Context, name: string) {
  ctx.db
    .query(`UPDATE ds_subscription SET wake=NULL,holder=NULL,until=NULL,digest=NULL
    WHERE root=? AND name=? AND until<=?`)
    .run(ctx.root, name, ctx.now())
  const sub = subscription(ctx, name)
  discover(ctx, sub)
  return sub
}

function enqueue(ctx: Context, name: string) {
  const sub = refreshed(ctx, name)
  if (sub.wake || sub.retry > ctx.now()) return
  const pending = links(ctx, sub).find((link) => link.tail > link.acked)
  if (!pending) return
  const wake = 'w_' + randomUUID()
  const generation = sub.generation + 1
  ctx.db
    .query('UPDATE ds_subscription SET wake=?,generation=? WHERE id=?')
    .run(wake, generation, sub.id)
  if (sub.kind === DeliveryType.pull) {
    const event = {
      type: 'wake',
      subscription_id: name,
      stream: pending.path,
      generation,
      ts: ctx.now(),
    }
    ctx.streams.append(ctx.root + sub.destination, JSON.stringify(event), {
      contentType: 'application/json',
    })
    return
  }
  const granted = acquire(ctx, { ...sub, wake, generation }, DeliveryType.webhook)
  return { sub, granted }
}

type Delivery = NonNullable<ReturnType<typeof enqueue>>

function retry(ctx: Context, sub: Subscription, wake: string) {
  const delay = Math.min(60_000, 1000 * 2 ** sub.attempts) * (0.8 + Math.random() * 0.4)
  ctx.db
    .query(`UPDATE ds_subscription
    SET wake=NULL,holder=NULL,digest=NULL,until=NULL,retry=?,attempts=attempts+1
    WHERE id=? AND wake=? AND removed=0`)
    .run(ctx.now() + Math.round(delay), sub.id, wake)
}

async function deliver(ctx: Context, { sub, granted }: Delivery) {
  const { token, wake_id, generation, streams } = granted
  const body = JSON.stringify({
    subscription_id: sub.name,
    wake_id,
    generation,
    streams,
    callback_token: token,
    callback_url: ctx.base + '__ds/subscriptions/' + encodeURIComponent(sub.name) + '/callback',
  })
  const send = transport(ctx.webhooks, sub.destination)
  const response = await send(signedRequest(ctx, sub.destination, body, sub.lease))
  if (!response.ok) {
    await response.body?.cancel()
    throw new Error('Webhook returned ' + response.status)
  }
  if (response.status === 204) return
  const reply: unknown = await response.json()
  if (
    !reply ||
    typeof reply !== 'object' ||
    !('done' in reply) ||
    reply.done !== true ||
    ctx.signal.aborted
  )
    return
  const acks = streams
    .filter((s) => s.has_pending)
    .map((s) => ({ stream: s.path, offset: s.tail_offset }))
  const input = { wake_id, generation, done: true, acks }
  ctx.db
    .transaction(() => confirm(ctx, subscription(ctx, sub.name), input, 'Bearer ' + token))
    .immediate()
}

function schedule(ctx: Context, delivery: Delivery) {
  void deliver(ctx, delivery).catch((error: unknown) => {
    if (ctx.signal.aborted || (error instanceof ControlError && error.code === 'FENCED')) return
    retry(ctx, delivery.sub, delivery.granted.wake_id)
    ctx.onError(error)
  })
}

export function dispatcher(ctx: Context) {
  const prepare = ctx.db.transaction((name: string) => enqueue(ctx, name))
  function start(name: string) {
    try {
      const delivery = prepare.immediate(name)
      if (delivery) schedule(ctx, delivery)
    } catch (error) {
      ctx.onError(error)
    }
  }
  return function tick() {
    if (ctx.signal.aborted || ctx.db.inTransaction) return
    for (const { name } of due(ctx)) start(name)
  }
}
