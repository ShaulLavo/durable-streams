import type { Page } from './model'
import type { Packed } from './planner'

function views(body: Uint8Array, bounds: Uint32Array) {
  const rows: Uint8Array[] = []
  for (let i = 0; i < bounds.length; i += 2) rows.push(body.subarray(bounds[i], bounds[i + 1]))
  return rows
}

export function unpack({ bounds, ...page }: Packed): Page {
  let records: Uint8Array[] | undefined
  return {
    ...page,
    get rows() {
      return (records ??= views(page.body, bounds))
    },
  }
}

export function pageBody(page: Page) {
  return page.body
}
