import type { Database } from 'bun:sqlite'
import type { StreamOptions } from './model'
import { api, createStore } from './store'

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
export { pageBody } from './page'

export function createDurableStreams(db: Database, options: StreamOptions = {}) {
  return api(createStore(db, options))
}

export type DurableStreams = ReturnType<typeof createDurableStreams>
