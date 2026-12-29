import { createHash, createPublicKey, sign, type KeyObject } from 'node:crypto'
import type { Context, Webhooks } from './types'
import { fail } from './types'

export function digest(text: string) {
  return createHash('sha256').update(text).digest('base64url')
}

function publicInfo(key: KeyObject) {
  const pub = key.type === 'public' ? key : createPublicKey(key)
  if (pub.asymmetricKeyType !== 'ed25519') throw new TypeError('Expected an Ed25519 signing key')
  const { x } = pub.export({ format: 'jwk' })
  if (!x) throw new TypeError('Missing public key')
  const fields = { crv: 'Ed25519', kty: 'OKP', x }
  return { ...fields, alg: 'EdDSA', use: 'sig', kid: 'ds_' + digest(JSON.stringify(fields)) }
}

export function keyset(config: Webhooks | undefined) {
  if (!config) return { keys: [] }
  return { keys: [config.key, ...(config.previous ?? [])].map(publicInfo) }
}

export function signing(ctx: Context) {
  if (!ctx.webhooks) fail('WEBHOOK_URL_REJECTED')
  const { kid } = publicInfo(ctx.webhooks.key)
  return { kid, alg: 'ed25519', jwks_url: ctx.base + '__ds/jwks.json' }
}

function local(url: URL) {
  return url.protocol === 'http:' && (url.hostname === '127.0.0.1' || url.hostname === 'localhost')
}

export function transport(config: Webhooks | undefined, destination: string) {
  if (!config || !URL.canParse(destination)) fail('WEBHOOK_URL_REJECTED')
  const url = new URL(destination)
  if (url.username || url.password || url.hash) fail('WEBHOOK_URL_REJECTED')
  if (config.allowLocalDevelopment && local(url))
    return (request: Request) => fetch(request, { redirect: 'error' })
  const send = config.destinations?.get(url.href)
  if (url.protocol !== 'https:' || !send) fail('WEBHOOK_URL_REJECTED')
  return send
}

export function signedRequest(ctx: Context, url: string, body: string, timeout: number) {
  if (!ctx.webhooks) fail('WEBHOOK_URL_REJECTED')
  const { kid } = signing(ctx)
  const timestamp = Math.floor(ctx.now() / 1000)
  const signature = sign(null, Buffer.from(timestamp + '.' + body), ctx.webhooks.key).toString(
    'base64url',
  )
  return new Request(url, {
    method: 'POST',
    body,
    redirect: 'error',
    signal: AbortSignal.any([ctx.signal, AbortSignal.timeout(Math.min(timeout, 30_000))]),
    headers: {
      'Content-Type': 'application/json',
      'Webhook-Signature': `t=${timestamp},kid=${kid},ed25519=${signature}`,
    },
  })
}
