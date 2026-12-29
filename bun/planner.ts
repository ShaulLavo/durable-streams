import { createRequire } from 'node:module'
import type { AppendOptions, CreateOptions, Page, Receipt } from './model'
import { StreamError } from './model'

export type Packed = Omit<Page, 'rows'> & { bounds: Uint32Array }
type Cell = string | number | null | Uint8Array
export type Query = (sql: string, params: Cell[]) => (Cell | bigint)[][]
interface Limits {
  now: number
  max: number
  records: number
  bytes: number
}
type Pair = [string, string]
export interface Incoming {
  method: string
  path: string
  url: string
  headers: Pair[]
  query: Pair[]
}
export interface Checkpoint {
  id: number
  after: number
  cursor: string
  events: boolean
}
export interface Reply {
  status: number
  headers: Pair[]
  body: Uint8Array
  follow?: Checkpoint
  changed: boolean
}
export type Step = Reply | { wait: Checkpoint }
type Reject = { status: number; error: string; headers: Pair[] }
interface Created {
  offset: string
  created: boolean
  closed: boolean
  contentType: string
}

export interface Root {
  baseUrl: string
  root: string
  keyId?: string
  jwks: string
  destinations: string[]
  allowLocal: boolean
}
export interface Delivery {
  url: string
  body: string
  timeout: number
}
type Control = { method: string; path: string; authorization: string; token: string }
interface Planner {
  schema(): string
  subscriptionSchema(): string
  control(query: Query, root: Root, now: number, call: Control, body: Uint8Array): Reply
  due(query: Query, root: Root, now: number): string[] | Reject
  prepare(
    query: Query,
    root: Root,
    now: number,
    name: string,
    id: string,
    token: string,
  ): Delivery | { stream: string } | null | Reject
  settle(
    query: Query,
    root: Root,
    now: number,
    name: string,
    id: string,
    jitter?: number,
  ): boolean | Reject
  create(
    query: Query,
    s: Limits,
    path: string,
    options: CreateOptions,
    body: Uint8Array,
  ): Created | Reject
  append(
    query: Query,
    s: Limits,
    path: string,
    options: AppendOptions,
    body: Uint8Array,
  ): Receipt | Reject
  read(query: Query, s: Limits, path: string, offset: string): Packed | Reject
  remove(query: Query, s: Limits, path: string): boolean | Reject
  collect(query: Query, s: Limits, limit: number): number | Reject
  handle(query: Query, s: Limits, request: Incoming, body: Uint8Array): Step | Reject
  resume(
    query: Query,
    s: Limits,
    path: string,
    checkpoint: Checkpoint,
    timeout: boolean,
  ): Step | Reject
}

const load = createRequire(import.meta.url)
export const engine: Planner = load('../dist/planner.node')

function rejected(value: unknown): value is Reject {
  return (
    typeof value === 'object' &&
    value !== null &&
    'error' in value &&
    typeof value.error === 'string' &&
    'status' in value &&
    typeof value.status === 'number' &&
    'headers' in value &&
    Array.isArray(value.headers)
  )
}

// Throw inside the transaction. A returned HTTP error would commit a partial batch.
export function unwrap<T>(value: T | Reject): T {
  if (rejected(value))
    throw new StreamError(value.status, value.error, Object.fromEntries(value.headers))
  return value
}
