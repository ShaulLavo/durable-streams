import type { Database } from 'bun:sqlite'
import { readFileSync } from 'node:fs'

const schema = readFileSync(new URL('../src/schema.sql', import.meta.url), 'utf8')
export const inherited = readFileSync(new URL('../src/inherited.sql', import.meta.url), 'utf8')

export function install(db: Database) {
  db.transaction(() => db.exec(schema)).immediate()
}
