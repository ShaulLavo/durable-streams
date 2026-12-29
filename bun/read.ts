import type { Page } from './model'

export function pageBody({ rows, contentType }: Page) {
  if (contentType !== 'application/json') {
    if (rows.length === 1 && rows[0]) return rows[0]
    return Buffer.concat(rows)
  }
  const size = rows.reduce((n, row) => n + row.byteLength, Math.max(1, rows.length) + 1)
  const out = new Uint8Array(size)
  out[0] = 91
  let offset = 1
  for (const row of rows) {
    if (offset > 1) out[offset++] = 44
    out.set(row, offset)
    offset += row.length
  }
  out[offset] = 93
  return out
}
