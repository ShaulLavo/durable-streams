import type { Database } from 'bun:sqlite'
import { handle } from './http'
import type { StreamOptions } from './model'
import { createStore } from './store'

export {
  StreamError,
  type AppendOptions,
  type CreateOptions,
  type StreamOptions,
  type Fork,
  type Producer,
  type Page,
  type Receipt,
} from './model'
export { pageBody } from './read'

export function createDurableStreams(db: Database, options: StreamOptions = {}) {
  const store = createStore(db, options)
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

export type DurableStreams = ReturnType<typeof createDurableStreams>
