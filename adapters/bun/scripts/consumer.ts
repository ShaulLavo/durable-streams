import { mkdtempSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

const dir = mkdtempSync(join(tmpdir(), 'streams-consumer-'))
function run(args: string[], cwd = process.cwd()) {
  const result = Bun.spawnSync(args, { cwd, stderr: 'inherit' })
  if (!result.success) throw new Error(args.join(' ') + ' failed\n' + result.stdout.toString())
  return result.stdout.toString().trim()
}

const smoke = `
import assert from "node:assert/strict"
import { Database } from "bun:sqlite"
import { createDurableStreams, pageBody } from "@shaulavo/durable-streams"
import { createSubscribedStreams } from "@shaulavo/durable-streams/subscriptions"
using db = new Database(":memory:")
using streams = createDurableStreams(db)
streams.create("/log", { contentType: "application/json" })
const receipt = streams.append("/log", "[1,2]", { close:true })
assert.equal(new TextDecoder().decode(pageBody(streams.read("/log"))), "[1,2]")
using worker = createSubscribedStreams(db, {baseUrl:"https://example.org/", onError:e=>{throw e}})
const res = await worker.fetch(new Request("https://example.org/log"))
assert.equal(res.headers.get("Stream-Next-Offset"), receipt.offset)
assert.equal(res.headers.get("Stream-Closed"), "true")
assert.deepEqual(await res.json(), [1,2])
`

try {
  const name = run(['npm', 'pack', '--ignore-scripts', '--silent', '--pack-destination', dir])
  const tarball = join(dir, name)
  process.stdout.write(
    run(
      [process.execPath, 'run', 'standards', 'publint', tarball],
      join(import.meta.dir, '../../..'),
    ) + '\n',
  )
  writeFileSync(join(dir, 'package.json'), '{"private":true,"type":"module"}')
  writeFileSync(join(dir, 'smoke.ts'), smoke)
  run([process.execPath, 'add', '--ignore-scripts', '--offline', tarball], dir)
  run([process.execPath, 'smoke.ts'], dir)
  process.stdout.write('Verified the packed consumer and both entry points.\n')
} finally {
  rmSync(dir, { recursive: true, force: true })
}
