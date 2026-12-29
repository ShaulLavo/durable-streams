import { unpack } from './page'
import { handle, readOnly } from './http'
import type { Database } from 'bun:sqlite'
import type { AppendOptions, Body, CreateOptions, StreamOptions } from './model'
import { bytes, integer, StreamError } from './model'
import { engine, unwrap, type Checkpoint, type Incoming, type Query } from './native'
import { createWakeups } from './http/wake'

function positive(value: number) {
  if (integer(value) < 1 || value > 2147483647)
    throw new RangeError('Expected a positive 32-bit limit')
  return value
}

function busySnapshot(error: unknown) {
  if (!(error instanceof Error) || !('code' in error)) return false
  return error.code === 'SQLITE_BUSY_SNAPSHOT' || error.code === 'SQLITE_BUSY'
}

function transaction<T>(db: Database, mode: 'read' | 'write', run: () => T) {
  const tx = db.transaction(run)
  if (mode === 'write') return tx.immediate()
  try {
    return tx.deferred()
  } catch (error) {
    if (db.inTransaction || !busySnapshot(error)) throw error
    return tx.immediate()
  }
}

export function createStore(db: Database, options: StreamOptions) {
  const now = options.now ?? Date.now
  const max = positive(options.maxBodyBytes ?? 16 * 1024 * 1024)
  const records = positive(options.pageRecords ?? 512)
  const size = positive(options.pageBytes ?? 1024 * 1024)
  const recheck = positive(options.recheckMs ?? 1000)
  const timeout = positive(options.pollTimeoutMs ?? 15000)
  const root = options.root ?? '/'
  const wake = createWakeups()
  const query: Query = (sql, params) => db.query(sql).values(...params)
  db.transaction(() => db.exec(engine.schema())).immediate()

  function settings() {
    if (wake.signal.aborted) throw new StreamError(503, 'Stream adapter disposed')
    return { now: now(), max, records, bytes: size }
  }
  function ready() {
    if (db.inTransaction) throw new StreamError(503, 'Connection inside a host transaction')
  }
  function changed(path: string) {
    if (!db.inTransaction) return wake.notify(path)
    queueMicrotask(() => {
      if (!wake.signal.aborted && !db.inTransaction) wake.notify(path)
    })
  }
  function create(path: string, options: CreateOptions = {}) {
    const data = bytes(options.body ?? '', max)
    const result = transaction(db, 'write', () =>
      unwrap(engine.create(query, settings(), path, options, data)),
    )
    if (result.created) changed(path)
    return result
  }
  const appendTx = db.transaction((path: string, options: AppendOptions, data: Uint8Array) =>
    unwrap(engine.append(query, settings(), path, options, data)),
  )
  function append(path: string, body: Body, options: AppendOptions = {}) {
    const data = bytes(body, max)
    const result = appendTx.immediate(path, options, data)
    if (!result.duplicate) changed(path)
    return result
  }
  function read(path: string, offset = '-1') {
    return unpack(
      transaction(db, 'read', () => unwrap(engine.read(query, settings(), path, offset))),
    )
  }
  function remove(path: string) {
    transaction(db, 'write', () => unwrap(engine.remove(query, settings(), path)))
    changed(path)
  }
  function collect(limit = 256) {
    return transaction(db, 'write', () =>
      unwrap(engine.collect(query, settings(), positive(limit))),
    )
  }
  function handle(request: Incoming, body: Uint8Array) {
    ready()
    const mode = readOnly(request.method) ? 'read' : 'write'
    const step = transaction(db, mode, () =>
      unwrap(engine.handle(query, settings(), request, body)),
    )
    if ('changed' in step && step.changed) changed(request.path)
    return step
  }
  function resume(path: string, previous: Checkpoint, timedOut: boolean) {
    ready()
    return transaction(db, 'read', () =>
      unwrap(engine.resume(query, settings(), path, previous, timedOut)),
    )
  }
  return {
    query,
    create,
    append,
    read,
    delete: remove,
    collect,
    handle,
    resume,
    timeout,
    recheck,
    wake,
    max,
    root,
  }
}
export type Store = ReturnType<typeof createStore>

export function api(store: Store) {
  return {
    create: store.create,
    append: store.append,
    delete: store.delete,
    read: store.read,
    collect: store.collect,
    fetch: (request: Request) => handle(store, request),
    [Symbol.dispose]: store.wake.dispose,
  }
}
