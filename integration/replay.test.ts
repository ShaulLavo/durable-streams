import * as fc from '@shaulavo/standards/dist/fast-check.js'
import { Database } from 'bun:sqlite'
import { expect, test } from 'bun:test'
import { createDurableStreams, type DurableStreams } from '../bun'

function replay(streams: DurableStreams, expected: number) {
  const records: Uint8Array[] = []
  let offset = '-1'
  while (records.length < expected) {
    const page = streams.read('/log', offset)
    expect(page.next).not.toBe(offset)
    expect(page.rows.length).toBeGreaterThan(0)
    records.push(...page.rows)
    offset = page.next
    if (page.upToDate) break
  }
  expect(records).toHaveLength(expected)
  return records
}

function checkBinary(values: Uint8Array[], budget: number) {
  using db = new Database(':memory:')
  using streams = createDurableStreams(db, { pageBytes: budget, pageRecords: 17 })
  streams.create('/log')
  for (const value of values) streams.append('/log', value)
  expect(replay(streams, values.length)).toEqual(values)
}

test('binary pages preserve arbitrary bytes and boundaries at any budget', () => {
  const records = fc.array(fc.uint8Array({ minLength: 1, maxLength: 256 }), {
    minLength: 2,
    maxLength: 32,
  })
  fc.assert(fc.property(records, fc.integer({ min: 1, max: 2048 }), checkBinary), { numRuns: 64 })
})

function checkJson(values: fc.JsonValue[]) {
  using db = new Database(':memory:')
  using streams = createDurableStreams(db, { pageRecords: 16 })
  const source = ['שלום 🚲', 'a\u0000b', '🌊\r\n', ...values]
  const encoded = JSON.stringify(source)
  streams.create('/log', { contentType: 'application/json', body: encoded, close: true })
  const decoder = new TextDecoder()
  const actual = replay(streams, source.length).map((row) => decoder.decode(row))
  expect(actual).toEqual(source.map((value) => JSON.stringify(value)))
}

test('packed JSON pages retain byte lengths of nested values and UTF-8 strings', () => {
  const values = fc.array(fc.jsonValue({ maxDepth: 2 }), { minLength: 8, maxLength: 40 })
  fc.assert(fc.property(values, checkJson), { numRuns: 64 })
})
