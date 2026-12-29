import type { Checkpoint, Reply, Step } from '../native'
import type { Store } from '../store'

interface Reader {
  store: Store
  path: string
  signal: AbortSignal
}

async function deliver({ store, path, signal }: Reader, first: Step): Promise<Reply> {
  const deadline = performance.now() + store.timeout
  let step = first
  while ('wait' in step) {
    const delay = Math.min(store.recheck, deadline - performance.now())
    if (delay > 0) await store.wake.wait(path, delay, signal)
    signal.throwIfAborted()
    step = store.resume(path, step.wait, performance.now() >= deadline)
  }
  return step
}

function events(reader: Reader, initial: Reply) {
  const cancelled = new AbortController()
  const signal = AbortSignal.any([reader.signal, cancelled.signal])
  const { store, path } = reader
  let previous: Checkpoint | undefined
  async function pull(controller: ReadableStreamDefaultController<Uint8Array>) {
    signal.throwIfAborted()
    const step = previous ? store.resume(path, previous, false) : initial
    const chunk = await deliver({ store, path, signal }, step)
    if (signal.aborted) return
    controller.enqueue(chunk.body)
    previous = chunk.follow
    if (!previous) controller.close()
  }
  return new ReadableStream<Uint8Array>(
    { pull, cancel: () => cancelled.abort() },
    { highWaterMark: 0 },
  )
}

export async function response(reader: Reader, step: Step) {
  const reply = await deliver(reader, step)
  const { status, headers, body } = reply
  if (reply.follow) return new Response(events(reader, reply), { status, headers })
  return new Response(body.byteLength ? body : null, { status, headers })
}
