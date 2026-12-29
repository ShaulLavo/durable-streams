import { configuration } from './input'
import { describe, discover, include, links, matches } from './links'
import { findSubscription, subscription } from './schema'
import { digest, signing } from './signing'
import type { Context, Subscription } from './types'
import { DeliveryType, fail } from './types'

export function details(ctx: Context, sub: Subscription) {
  const webhook =
    sub.kind === DeliveryType.webhook ? { url: sub.destination, signing: signing(ctx) } : undefined
  return {
    id: sub.name,
    subscription_id: sub.name,
    type: sub.kind,
    pattern: sub.pattern,
    streams: links(ctx, sub).map(describe),
    webhook,
    wake_stream: sub.kind === DeliveryType.pull ? sub.destination : null,
    lease_ttl_ms: sub.lease,
    created_at: new Date(sub.created).toISOString(),
    status: 'active',
    description: sub.description,
  }
}

function checkWake(ctx: Context, config: ReturnType<typeof configuration>) {
  if (config.kind !== DeliveryType.pull) return
  const { destination, pattern, streams } = config
  if (matches(pattern, destination) || streams.includes(destination)) fail('WAKE_CYCLE')
  const target = ctx.db
    .query(`SELECT 1 FROM ds_log WHERE path=? AND mime='application/json'
    AND deleted=0 AND closed=0 AND (expires IS NULL OR expires>?)`)
    .get(ctx.root + destination, ctx.now())
  if (!target) fail('INVALID_WAKE_STREAM')
}

export function register(ctx: Context, name: string, body: Record<string, unknown>) {
  const config = configuration(ctx, body)
  const hash = digest(JSON.stringify(config))
  const current = findSubscription(ctx, name)
  if (current) {
    if (current.removed || current.config !== hash) fail('SUBSCRIPTION_CONFLICT', 409)
    return { status: 200, body: details(ctx, current) }
  }
  checkWake(ctx, config)
  ctx.db
    .query(`INSERT INTO ds_subscription(root,name,config,kind,pattern,destination,lease,description,created)
    VALUES(?,?,?,?,?,?,?,?,?)`)
    .run(
      ctx.root,
      name,
      hash,
      config.kind,
      config.pattern,
      config.destination,
      config.lease,
      config.description,
      ctx.now(),
    )
  const sub = subscription(ctx, name)
  discover(ctx, sub, true)
  include(ctx, sub, config.streams)
  return { status: 201, body: details(ctx, sub) }
}

export function unregister(ctx: Context, sub: Subscription) {
  ctx.db
    .query(`UPDATE ds_subscription SET removed=1,wake=NULL,digest=NULL,holder=NULL,until=NULL
    WHERE id=?`)
    .run(sub.id)
  ctx.db.query('DELETE FROM ds_link WHERE subscription=?').run(sub.id)
}
