import { copyFileSync, mkdirSync, statSync } from 'node:fs'
import { join } from 'node:path'

function libraryName() {
  if (process.platform === 'win32') return 'durable_streams_node.dll'
  if (process.platform === 'darwin') return 'libdurable_streams_node.dylib'
  return 'libdurable_streams_node.so'
}

const target = process.env.CARGO_TARGET_DIR ?? '../../target'
const addon = join(target, 'release', libraryName())
mkdirSync('dist', { recursive: true })
copyFileSync(addon, 'dist/planner.node')
process.stdout.write(`Native planner ${statSync(addon).size} bytes\n`)
