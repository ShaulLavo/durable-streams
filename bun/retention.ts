import type { Database } from 'bun:sqlite'
import type { CreateOptions, Head } from './model'
import { checkName, integer, invalid, StreamError } from './model'

function timestamp(input: string) {
  const match = /^(\d{4}-\d\d-\d\d)T\d\d:\d\d:\d\d(?:\.\d+)?(?:Z|[+-]\d\d:\d\d)$/iu.exec(input)
  const time = Date.parse(input)
  if (!match || !Number.isFinite(time)) invalid('Invalid expiry timestamp')
  const day = match[1]
  if (!day || !new Date(day).toISOString().startsWith(day)) invalid('Invalid date')
  return time
}

export function retention(config: CreateOptions, parent: Head | undefined, now: number) {
  if (config.ttl !== undefined && config.expiresAt !== undefined) invalid('Choose TTL or expiry')
  if (config.expiresAt !== undefined) return { expires: timestamp(config.expiresAt), ttl: null }
  const ttl = config.ttl ?? parent?.ttl ?? null
  if (ttl === null) return { ttl, expires: parent?.expires ?? null }
  return { ttl, expires: integer(now + integer(ttl) * 1000) }
}

export function find(db: Database, path: string) {
  return db.query<Head, [string]>('SELECT * FROM ds_log WHERE path=?').get(checkName(path))
}

export function expired(head: Head, now: number) {
  return head.expires !== null && head.expires <= now
}

export function lookup(db: Database, path: string, now: number) {
  const head = find(db, path)
  if (head?.deleted) throw new StreamError(410, 'Stream removed')
  if (!head || expired(head, now)) throw new StreamError(404, 'Unknown stream')
  return head
}

export function touch(db: Database, head: Head, now: number) {
  if (head.ttl === null) return
  db.query('UPDATE ds_log SET expires=? WHERE id=?').run(now + head.ttl * 1000, head.id)
}

function purge(db: Database, id: number) {
  db.query('DELETE FROM ds_record WHERE stream=?').run(id)
  db.query('DELETE FROM ds_writer WHERE stream=?').run(id)
  db.query('DELETE FROM ds_log WHERE id=?').run(id)
}

export function remove(db: Database, head: Head) {
  let current: Head | null = head
  while (current) {
    const { id, parent }: Head = current
    if (db.query('SELECT 1 FROM ds_log WHERE parent=? LIMIT 1').get(id)) {
      db.query('UPDATE ds_log SET deleted=1 WHERE id=?').run(id)
      return
    }
    purge(db, id)
    if (parent === null) return
    current = db.query<Head, [number]>('SELECT * FROM ds_log WHERE id=? AND deleted=1').get(parent)
  }
}

export function collect(db: Database, now: number, limit: number) {
  const rows = db
    .query<Head, [number, number]>(
      'SELECT * FROM ds_log WHERE expires<=? AND deleted=0 ORDER BY expires LIMIT ?',
    )
    .all(now, integer(limit))
  for (const row of rows) remove(db, row)
  return rows.length
}
