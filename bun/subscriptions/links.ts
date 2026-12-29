import { DeliveryType } from './types'
import type { Context, Link, Subscription } from './types'
import { wireOffset } from '../planner'

// One remembered ** position is enough to backtrack over whole path segments.
export function matches(pattern: string | null, path: string) {
  if (!pattern) return false
  const parts = pattern.split('/')
  const segments = path.split('/')
  let star = -1
  let checkpoint = 0
  let i = 0
  let j = 0
  while (j < segments.length) {
    if (parts[i] === '**') {
      star = i++
      checkpoint = j
      continue
    }
    if (parts[i] === '*' || parts[i] === segments[j]) {
      i++
      j++
      continue
    }
    if (star < 0) return false
    i = star + 1
    j = ++checkpoint
  }
  return parts.slice(i).every((part) => part === '**')
}

interface Log {
  id: number
  path: string
  tail: number
}

function attach(
  ctx: Context,
  sub: Subscription,
  path: string,
  log: Log | null,
  explicit: boolean,
  acked: number,
) {
  ctx.db
    .query(`INSERT INTO ds_link(subscription,path,log,explicit,acked) VALUES(?,?,?,?,?)
    ON CONFLICT(subscription,path) DO UPDATE SET
      explicit=max(ds_link.explicit,excluded.explicit), log=excluded.log,
      acked=CASE WHEN ds_link.log IS excluded.log THEN ds_link.acked ELSE excluded.acked END,
      through=CASE WHEN ds_link.log IS excluded.log THEN ds_link.through END`)
    .run(sub.id, path, log?.id ?? null, Number(explicit), acked)
}

export function include(ctx: Context, sub: Subscription, paths: string[]) {
  const get = ctx.db.query<
    Log,
    [string, number]
  >(`SELECT id,path,tail FROM ds_log WHERE path=? AND deleted=0
    AND (expires IS NULL OR expires>?)`)
  for (const path of paths) {
    const log = get.get(ctx.root + path, ctx.now())
    attach(ctx, sub, path, log, true, log?.tail ?? 0)
  }
}

export function exclude(ctx: Context, sub: Subscription, path: string) {
  const sql = matches(sub.pattern, path)
    ? 'UPDATE ds_link SET explicit=0 WHERE subscription=? AND path=?'
    : 'DELETE FROM ds_link WHERE subscription=? AND path=? AND explicit=1'
  ctx.db.query(sql).run(sub.id, path)
}

function relevant(ctx: Context, sub: Subscription, path: string) {
  if (sub.kind === DeliveryType.pull && path === sub.destination) return false
  if (matches(sub.pattern, path)) return true
  return Boolean(
    ctx.db
      .query('SELECT 1 FROM ds_link WHERE subscription=? AND path=? AND explicit=1')
      .get(sub.id, path),
  )
}

// AUTOINCREMENT gives discovery an ordered, durable creation cursor, even across restarts.
export function discover(ctx: Context, sub: Subscription, backfill = false) {
  const { db, root } = ctx
  const logs = db
    .query<Log, [number, number]>(`SELECT id,path,tail FROM ds_log WHERE id>? AND deleted=0
    AND (expires IS NULL OR expires>?) ORDER BY id`)
    .all(sub.watermark, ctx.now())
  for (const log of logs) {
    if (!log.path.startsWith(root)) continue
    const path = log.path.slice(root.length)
    if (!relevant(ctx, sub, path)) continue
    attach(ctx, sub, path, log, false, backfill ? log.tail : 0)
  }
  db.query(
    'UPDATE ds_subscription SET watermark=(SELECT coalesce(max(id),0) FROM ds_log) WHERE id=?',
  ).run(sub.id)
}

export function links(ctx: Context, sub: Subscription) {
  return ctx.db
    .query<Link, [number, number]>(`
    SELECT m.path,m.explicit,m.acked,m.through,coalesce(l.tail,0) AS tail
    FROM ds_link m LEFT JOIN ds_log l ON m.log=l.id AND l.deleted=0 AND (l.expires IS NULL OR l.expires>?)
    WHERE m.subscription=? ORDER BY m.path`)
    .all(ctx.now(), sub.id)
}

export function describe(link: Link) {
  return {
    path: link.path,
    link_type: link.explicit ? 'explicit' : 'glob',
    acked_offset: wireOffset(link.acked),
    tail_offset: wireOffset(link.tail),
    has_pending: link.tail > link.acked,
  }
}

export function snapshot(ctx: Context, sub: Subscription) {
  const rows = links(ctx, sub)
  const save = ctx.db.query('UPDATE ds_link SET through=? WHERE subscription=? AND path=?')
  for (const row of rows) save.run(row.tail, sub.id, row.path)
  return rows.map(describe)
}
