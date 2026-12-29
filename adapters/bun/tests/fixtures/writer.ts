import { Database } from 'bun:sqlite'
import { createDurableStreams } from '../../src'
import { board, producer, event } from './database'

const filename = process.argv[2]
if (!filename) throw new Error('Expected the application database')
const db = new Database(filename)
const streams = createDurableStreams(db)
await Bun.write(Bun.stdout, Uint8Array.of(1))
const command = await Bun.stdin.stream().getReader().read()
if (command.value?.[0] !== 1) throw new Error('Missing commit signal')

db.transaction(() => {
  db.run('UPDATE note SET body=? WHERE id=42', ['committed'])
  streams.append(board, event, { producer })
}).immediate()
// Exit before any queued wakeup or client acknowledgement can run.
process.exit(0)
