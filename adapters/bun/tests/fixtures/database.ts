import { Database } from 'bun:sqlite'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

export function temporary() {
  const directory = mkdtempSync(join(tmpdir(), 'durable-streams-'))
  const filename = join(directory, 'app.sqlite')
  function open() {
    const db = new Database(filename)
    db.exec('PRAGMA journal_mode=WAL; PRAGMA foreign_keys=ON; PRAGMA busy_timeout=5000')
    return db
  }
  return {
    filename,
    open,
    [Symbol.dispose]: () => rmSync(directory, { recursive: true, force: true }),
  }
}

export const producer = { id: 'editor', epoch: 7, seq: 0 }
export const board = '/v1/stream/boards/42'
export const event = '{"note":42,"body":"committed"}'
export const request = (query: string) => new Request('http://localhost' + board + query)
