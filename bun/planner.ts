import { createRequire } from 'node:module'
type Counters = Readonly<{ epoch: number; seq: number }>
export type Producer = Counters & Readonly<{ id: string }>
export type Decision = {
  status: 200 | 204 | 400 | 403 | 409
  tail: number
  offset: string
  ranges?: number[]
  current?: number
  expected?: number
}
interface Planner {
  planAppend(
    body: Uint8Array,
    tail: number,
    json: boolean,
    state?: {
      initial: boolean
      closed: boolean
      closedBy?: string
      seq?: string
      lastSeq?: string
      close: boolean
      producer?: Producer
      prior?: Counters
    },
  ): Decision
  wireOffset(index: number): string
  planRead(
    tail: number,
    closed: boolean,
    offset: string,
    limit: number,
  ): {
    after: number
    count: number
    next: string
    upToDate: boolean
    closed: boolean
  } | null
}

const load = createRequire(import.meta.url)
const planner: Planner = load('../dist/planner.node')
export const { planRead, planAppend, wireOffset } = planner
