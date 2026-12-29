import { Database } from 'bun:sqlite'
import { createDurableStreams } from '../bun'
import { board, producer, event } from './temp'

const filename = process.argv[2]
if (!filename) throw new Error('Expected the application database')
const db = new Database(filename)
const streams = createDurableStreams(db)
db.transaction(() => {
  db.run('UPDATE note SET body=? WHERE id=42', ['committed'])
  streams.append(board, event, { producer })
}).immediate()
// Exit before any queued wakeup or client acknowledgement can run.
process.exit(0)
