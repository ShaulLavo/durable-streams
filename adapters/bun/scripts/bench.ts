import { Database } from 'bun:sqlite'
import { statSync } from 'node:fs'
import { createDurableStreams, pageBody } from '../src'

const count = 20_000
const name = '/v1/stream/board'
const payload = '{"id":42,"text":"example edit"}'
const data = new TextEncoder().encode(payload)

function measure(label: string, operations: number, run: () => number) {
  const cpu = process.cpuUsage()
  const start = Bun.nanoseconds()
  const check = run()
  const elapsed = Bun.nanoseconds() - start
  const { user, system } = process.cpuUsage(cpu)
  if (check !== operations) throw new Error(`Expected ${operations} operations, got ${check}`)
  const ns = Math.round(elapsed / operations)
  const cpuNs = Math.round(((user + system) * 1000) / operations)
  process.stdout.write(
    `${label}: ${ns} ns/op, ${cpuNs} cpu ns/op, ${Math.round((1e9 * operations) / elapsed)} ops/s\n`,
  )
}

using db = new Database(':memory:')
using streams = createDurableStreams(db)

function fill(path: string, n: number) {
  streams.create(path, { contentType: 'application/json' })
  for (let i = 0; i < n; i++) streams.append(path, data)
  return (
    db.query<{ tail: number }, [string]>('SELECT tail FROM ds_log WHERE path=?').get(path)?.tail ??
    0
  )
}

function replay(path: string) {
  let total = 0
  let offset = '-1'
  for (;;) {
    const page = streams.read(path, offset)
    if (pageBody(page).length !== 1 + (data.length + 1) * page.rows.length)
      throw new Error('Invalid page size')
    total += page.rows.length
    if (page.upToDate) return total
    offset = page.next
  }
}

process.stdout.write(
  `Bun ${Bun.version} ${process.platform}/${process.arch}, ${statSync('dist/planner.node').size} bytes, in-memory SQLite\n`,
)
fill('/warmup', 2_000)
replay('/warmup')
measure('SQLite JSON append and commit', count, () => fill(name, count))
measure('SQLite replay and encode', count, () => replay(name))
const batch = new TextEncoder().encode(
  '[' + Array.from({ length: 100 }, () => payload).join(',') + ']',
)
measure('SQLite JSON batches of 100', count, () => {
  streams.create('/many', { contentType: 'application/json' })
  for (let i = 0; i < count; i += 100) streams.append('/many', batch)
  return (
    db.query<{ tail: number }, []>("SELECT tail FROM ds_log WHERE path='/many'").get()?.tail ?? 0
  )
})
