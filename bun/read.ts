import type { Database } from 'bun:sqlite'
import { planRead, wireOffset } from './planner'
import type { EventRow, Head } from './model'
import { invalid, StreamError } from './model'
import { inherited } from './schema'
import { lookup, touch } from './retention'

const local = `
  SELECT position,body,batchEnd FROM ds_record
  WHERE stream=?1 AND position>?2 AND position<=?3 ORDER BY position`

function range(db: Database, head: Head, after: number, count: number) {
  const sql = after < head.inherited ? inherited : local
  return db.query<EventRow, [number, number, number]>(sql).iterate(head.id, after, after + count)
}

function select(head: Head, offset: string, records: number) {
  const plan =
    planRead(head.tail, Boolean(head.closed), offset, records) ?? invalid('Invalid offset')
  if (plan.after < head.earliest) throw new StreamError(410, 'Offset expired')
  return plan
}

export function forkAnchor(head: Head, offset: string) {
  if (offset === '0000000000000000_0000000000000000') return 0
  if (offset === 'now') invalid('A fork requires a concrete boundary')
  return select(head, offset, 1).after
}

export function forkRecord(db: Database, head: Head, after: number) {
  if (after >= head.tail) invalid('No record at the fork boundary')
  const sql = after < head.inherited ? inherited : local
  const row = db.query<EventRow, [number, number, number]>(sql).get(head.id, after, after + 1)
  if (!row || row.position !== after + 1) throw new Error('Missing source record')
  return row
}

interface Limits {
  records: number
  bytes: number
}

function pageRows(db: Database, head: Head, after: number, count: number, limit: number) {
  const rows: Uint8Array[] = []
  let size = 0
  for (const { position, body } of range(db, head, after, count)) {
    if (position !== after + rows.length + 1) throw new Error('Noncontiguous replay')
    size += body.byteLength
    if (size > limit && rows.length) return rows
    rows.push(body)
  }
  if (rows.length !== count) throw new Error('Incomplete replay')
  return rows
}

export function read(
  db: Database,
  path: string,
  offset: string,
  limits: Limits,
  now: number,
  expectedId?: number,
) {
  const head = lookup(db, path, now)
  if (expectedId !== undefined && head.id !== expectedId)
    throw new StreamError(410, 'Stream replaced')
  const rangePlan = select(head, offset, limits.records)
  const { after, count } = rangePlan
  const rows = count ? pageRows(db, head, after, count, limits.bytes) : []
  const complete = rows.length === count
  const next = complete ? rangePlan.next : wireOffset(after + rows.length)
  touch(db, head, now)
  return {
    id: head.id,
    contentType: head.mime,
    after,
    rows,
    next,
    closed: complete && rangePlan.closed,
    upToDate: complete && rangePlan.upToDate,
  }
}

export type Page = ReturnType<typeof read>

export function pageBody({ rows, contentType }: Page) {
  if (contentType !== 'application/json') {
    if (rows.length === 1 && rows[0]) return rows[0]
    return Buffer.concat(rows)
  }
  const size = rows.reduce((n, row) => n + row.byteLength, Math.max(1, rows.length) + 1)
  const out = new Uint8Array(size)
  out[0] = 91
  let offset = 1
  for (const row of rows) {
    if (offset > 1) out[offset++] = 44
    out.set(row, offset)
    offset += row.length
  }
  out[offset] = 93
  return out
}
