import { headers } from './headers'
import { response } from './live'
import { StreamError } from '../model'
import type { Store } from '../store'

export function readOnly(method: string) {
  return method === 'GET' || method === 'HEAD'
}

export async function payload(request: Request, limit: number) {
  if (!request.body) return new Uint8Array()
  const tooLarge = new StreamError(413, 'Payload too large')
  if (Number(request.headers.get('Content-Length')) > limit) throw tooLarge
  const parts: Uint8Array[] = []
  let length = 0
  for await (const chunk of request.body) {
    length += chunk.byteLength
    if (length > limit) throw tooLarge
    parts.push(chunk)
  }
  if (parts.length === 1 && parts[0]) return parts[0]
  return Buffer.concat(parts, length)
}

function allowed(root: string, path: string) {
  if (!path.startsWith(root)) throw new StreamError(404, 'Unknown stream')
  const relative = path.slice(root.length)
  if (relative === '__ds' || relative.startsWith('__ds/'))
    throw new StreamError(404, 'Reserved path')
}

export async function handle(store: Store, request: Request) {
  try {
    const url = new URL(request.url)
    const path = url.pathname
    allowed(store.root, path)
    const source = request.headers.get('Stream-Forked-From')
    if (source) allowed(store.root, source)
    const body = request.body ? await payload(request, store.max) : new Uint8Array()
    const step = store.handle(
      {
        method: request.method,
        path,
        url: request.url,
        headers: Array.from(request.headers),
        query: Array.from(url.searchParams),
      },
      body,
    )
    return await response({ store, path, signal: request.signal }, step)
  } catch (error) {
    if (!(error instanceof StreamError)) throw error
    const output = headers('text/plain')
    for (const [key, value] of Object.entries(error.headers)) output.set(key, value)
    return new Response(request.method === 'HEAD' ? null : error.message, {
      status: error.status,
      headers: output,
    })
  }
}
