import { createHash, createPublicKey, sign, type KeyObject } from 'node:crypto'
import type { Delivery, Root } from '../planner'

export interface Webhooks {
  key: KeyObject
  previous?: readonly KeyObject[]
  destinations?: ReadonlyMap<string, (request: Request) => Promise<Response>>
  allowLocalDevelopment?: boolean
}

function publicInfo(key: KeyObject) {
  const pub = key.type === 'public' ? key : createPublicKey(key)
  if (pub.asymmetricKeyType !== 'ed25519') throw new TypeError('Expected an Ed25519 signing key')
  const { x } = pub.export({ format: 'jwk' })
  if (!x) throw new TypeError('Missing public key')
  const fields = { crv: 'Ed25519', kty: 'OKP', x }
  const kid = 'ds_' + createHash('sha256').update(JSON.stringify(fields)).digest('base64url')
  return { ...fields, alg: 'EdDSA', use: 'sig', kid }
}

function destination(raw: string) {
  const url = new URL(raw)
  if (url.protocol !== 'https:' || url.username || url.password || url.hash || raw !== url.href)
    throw new TypeError('Register an exact HTTPS webhook URL')
  return raw
}

export function mount(baseUrl: string, webhooks?: Webhooks): Root {
  const url = new URL(baseUrl)
  if (
    !['http:', 'https:'].includes(url.protocol) ||
    url.username ||
    url.password ||
    url.search ||
    url.hash
  )
    throw new TypeError('Invalid stream root')
  if (!url.pathname.endsWith('/')) url.pathname += '/'
  if (webhooks && webhooks.key.type !== 'private')
    throw new TypeError('Expected a private signing key')
  const keys = webhooks ? [webhooks.key, ...(webhooks.previous ?? [])].map(publicInfo) : []
  const destinations = Array.from(webhooks?.destinations?.keys() ?? [], destination)
  const key = keys[0]
  return {
    baseUrl: url.href,
    root: url.pathname,
    destinations,
    jwks: JSON.stringify({ keys }),
    allowLocal: webhooks?.allowLocalDevelopment ?? false,
    ...(key && { keyId: key.kid }),
  }
}

function transport(hooks: Webhooks, url: URL) {
  const local =
    url.protocol === 'http:' && (url.hostname === '127.0.0.1' || url.hostname === 'localhost')
  if (hooks.allowLocalDevelopment && local)
    return (request: Request) => fetch(request, { redirect: 'error' })
  const send = hooks.destinations?.get(url.href)
  if (!send) throw new TypeError('Unregistered delivery destination')
  return send
}

export async function deliver(hooks: Webhooks | undefined, job: Delivery, signal: AbortSignal) {
  if (!hooks) throw new TypeError('No webhook transport')
  const url = new URL(job.url)
  const send = transport(hooks, url)
  const timestamp = Math.floor(Date.now() / 1000)
  const signature = sign(null, Buffer.from(timestamp + '.' + job.body), hooks.key).toString(
    'base64url',
  )
  const { kid } = publicInfo(hooks.key)
  const response = await send(
    new Request(url.href, {
      method: 'POST',
      body: job.body,
      redirect: 'error',
      signal: AbortSignal.any([signal, AbortSignal.timeout(Math.min(job.timeout, 30_000))]),
      headers: {
        'Content-Type': 'application/json',
        'Webhook-Signature': `t=${timestamp},kid=${kid},ed25519=${signature}`,
      },
    }),
  )
  if (!response.ok) {
    await response.body?.cancel()
    throw new Error('Webhook returned ' + response.status)
  }
  if (response.status === 204) return false
  const reply: unknown = await response.json()
  return reply !== null && typeof reply === 'object' && 'done' in reply && reply.done === true
}
