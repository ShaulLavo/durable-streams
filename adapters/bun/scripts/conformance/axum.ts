import { join } from 'node:path'
import { runSuite } from './suite'

const executable = join(
  process.env.CARGO_TARGET_DIR ?? '../../target',
  'debug',
  'streams-axum-example',
)
const server = Bun.spawn([executable], { stderr: 'inherit', stdout: 'pipe' })
try {
  const first = await server.stdout.getReader().read()
  if (!first.value) throw new Error('The Rust example did not start')
  const url = new URL(new TextDecoder().decode(first.value).trim())
  if (url.hostname !== '127.0.0.1') throw new Error('Expected the local Rust example')
  process.exitCode = await runSuite(url.origin, 'native')
} finally {
  server.kill()
  await server.exited
}
