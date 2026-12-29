import type { Database } from 'bun:sqlite'
import { append, insert } from './append'
import type { CreateOptions, Fork, Head } from './model'
import { checkName, integer, invalid, mediaType, StreamError } from './model'
import { forkAnchor, forkRecord } from './read'
import { expired, find, remove, retention } from './retention'
import { wireOffset } from './planner'

function prefix(db: Database, parent: Head | undefined, fork: Fork | undefined) {
  if (!parent || !fork) return { inherited: 0 }
  const sub = integer(fork.subOffset ?? 0)
  if (sub && !fork.offset) invalid('Sub-offset requires an anchor')
  const anchor = fork.offset === undefined ? parent.tail : forkAnchor(parent, fork.offset)
  if (!sub) return { inherited: anchor }
  const row = forkRecord(db, parent, anchor)
  if (parent.mime === 'application/json') {
    if (anchor + sub > row.batchEnd) invalid('Sub-offset exceeds JSON batch')
    return { inherited: anchor + sub }
  }
  if (sub > row.body.length) invalid('Sub-offset exceeds binary record')
  if (sub === row.body.length) return { inherited: anchor + 1 }
  return { inherited: anchor, partial: row.body.subarray(0, sub) }
}

function current(db: Database, path: string, now: number) {
  const existing = find(db, path)
  if (!existing || !expired(existing, now) || existing.deleted) return existing
  remove(db, existing)
  return find(db, path)
}

function configuration(options: CreateOptions, parent: Head | undefined, now: number) {
  const mime = mediaType(options.contentType ?? parent?.mime ?? 'application/octet-stream')
  if (parent && mime !== parent.mime) throw new StreamError(409, 'Fork type differs from source')
  return {
    mime,
    parent: parent?.id ?? null,
    anchor: options.fork?.offset ?? null,
    sub: options.fork?.subOffset ?? 0,
    ...retention(options, parent, now),
  }
}

type Config = ReturnType<typeof configuration>

function validate(head: Head, config: Config, closed: boolean) {
  const sameExpiry =
    head.ttl === config.ttl && (head.ttl !== null || head.expires === config.expires)
  const sameSource =
    head.parent === config.parent && head.anchor === config.anchor && head.sub === config.sub
  if (
    head.deleted ||
    head.mime !== config.mime ||
    !sameSource ||
    !sameExpiry ||
    Boolean(head.closed) !== closed
  ) {
    throw new StreamError(409, 'Conflicting stream configuration')
  }
}

function initialize(db: Database, path: string, config: Config, start: ReturnType<typeof prefix>) {
  const { inherited, partial } = start
  const tail = inherited + Number(Boolean(partial))
  const head = db
    .query<
      Head,
      [
        string,
        string,
        number,
        number | null,
        number | null,
        number | null,
        string | null,
        number,
        number,
      ]
    >(
      `INSERT INTO ds_log(path,mime,tail,ttl,expires,parent,anchor,sub,inherited)
     VALUES(?,?,?,?,?,?,?,?,?) RETURNING *`,
    )
    .get(
      path,
      config.mime,
      tail,
      config.ttl,
      config.expires,
      config.parent,
      config.anchor,
      config.sub,
      inherited,
    )
  if (!head) throw new Error('Missing new stream')
  if (partial) insert(db, head.id, tail, tail, partial)
  return head
}

function sourceStream(db: Database, path: string, now: number) {
  const source = find(db, path)
  if (source?.deleted) throw new StreamError(409, 'Cannot fork a removed source')
  if (!source || expired(source, now)) throw new StreamError(404, 'Unknown source')
  if (source.earliest) throw new StreamError(410, 'Source prefix expired')
  return source
}

export function create(
  db: Database,
  path: string,
  options: CreateOptions,
  body: Uint8Array,
  now: number,
) {
  const { fork, close = false } = options
  const existing = current(db, checkName(path), now)
  const source = fork ? sourceStream(db, fork.from, now) : undefined
  const config = configuration(options, source, now)
  if (existing) {
    validate(existing, config, close)
    return {
      created: false,
      contentType: existing.mime,
      closed: close,
      offset: wireOffset(existing.tail),
    }
  }
  const start = prefix(db, source, fork)
  const head = initialize(db, path, config, start)
  const result =
    body.length || close
      ? append(db, head, body, { close }, now, true)
      : { offset: wireOffset(head.tail) }
  return { created: true, contentType: head.mime, closed: close, offset: result.offset }
}
