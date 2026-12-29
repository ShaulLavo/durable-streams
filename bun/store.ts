import type { Database } from 'bun:sqlite'
import { append } from './append'
import { create } from './create'
import type { AppendOptions, Body, CreateOptions, StreamOptions } from './model'
import { bytes, integer, StreamError } from './model'
import { read } from './read'
import { collect, lookup, remove } from './retention'
import { install } from './schema'
import { createWakeups } from './wake'

function positive(n: number) {
  if (integer(n) < 1 || n > 2147483647) throw new RangeError('Expected a positive 32-bit limit')
  return n
}

function busySnapshot(error: unknown) {
  if (!(error instanceof Error) || !('code' in error)) return false
  return error.code === 'SQLITE_BUSY_SNAPSHOT' || error.code === 'SQLITE_BUSY'
}

export function createStore(db: Database, options: StreamOptions) {
  const now = options.now ?? Date.now
  const max = positive(options.maxBodyBytes ?? 16 * 1024 * 1024)
  const limits = {
    bytes: positive(options.pageBytes ?? 1024 * 1024),
    records: positive(options.pageRecords ?? 512),
  }
  const recheck = positive(options.recheckMs ?? 1000)
  const timeout = positive(options.pollTimeoutMs ?? 15_000)
  const wake = createWakeups()
  install(db)

  function active() {
    if (wake.signal.aborted) throw new StreamError(503, 'Stream adapter disposed')
  }

  function ready() {
    active()
    if (db.inTransaction) throw new StreamError(503, 'Connection inside a host transaction')
  }

  function changed(path: string) {
    if (!db.inTransaction) return wake.notify(path)
    queueMicrotask(() => {
      if (!wake.signal.aborted && !db.inTransaction) wake.notify(path)
    })
  }

  const put = db.transaction((path: string, config: CreateOptions, data: Uint8Array) =>
    create(db, path, config, data, now()),
  )
  const post = db.transaction((path: string, data: Uint8Array, config: AppendOptions) => {
    const at = now()
    return append(db, lookup(db, path, at), data, config, at)
  })
  const page = db.transaction((path: string, offset: string, expectedId?: number) =>
    read(db, path, offset, limits, now(), expectedId),
  )
  const drop = db.transaction((path: string) => remove(db, lookup(db, path, now())))
  const sweep = db.transaction((limit: number) => collect(db, now(), limit))

  function createStream(path: string, config: CreateOptions = {}) {
    active()
    const result = put.immediate(path, config, bytes(config.body ?? '', max))
    if (result.created) changed(path)
    return result
  }

  function appendTo(path: string, input: Body, config: AppendOptions = {}) {
    active()
    const result = post.immediate(path, bytes(input, max), config)
    if (!result.duplicate) changed(path)
    return result
  }

  function readPage(path: string, offset = '-1') {
    active()
    return executeRead(path, offset)
  }

  function executeRead(path: string, offset: string, id?: number) {
    try {
      return page.deferred(path, offset, id)
    } catch (error) {
      if (db.inTransaction || !busySnapshot(error)) throw error
      return page.immediate(path, offset, id)
    }
  }

  function deleteStream(path: string) {
    active()
    drop.immediate(path)
    changed(path)
  }

  function gc(limit = 256) {
    active()
    return sweep.immediate(limit)
  }

  return {
    create: createStream,
    append: appendTo,
    read: readPage,
    resume: executeRead,
    delete: deleteStream,
    collect: gc,
    metadata: (path: string) => lookup(db, path, now()),
    ready,
    wake,
    recheck,
    timeout,
    max,
  }
}

export type Store = ReturnType<typeof createStore>
