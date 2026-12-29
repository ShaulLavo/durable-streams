import type { Database } from 'bun:sqlite'
import type { Context, Subscription } from './types'
import { fail } from './types'

const schema = `
  CREATE TABLE IF NOT EXISTS ds_subscription (
    id INTEGER PRIMARY KEY, root TEXT NOT NULL, name TEXT NOT NULL, config TEXT NOT NULL,
    kind TEXT NOT NULL CHECK(kind IN ('pull-wake','webhook')), pattern TEXT, destination TEXT NOT NULL,
    lease INTEGER NOT NULL, description TEXT, created INTEGER NOT NULL, watermark INTEGER NOT NULL DEFAULT 0,
    generation INTEGER NOT NULL DEFAULT 0, wake TEXT, digest TEXT, holder TEXT, until INTEGER,
    attempts INTEGER NOT NULL DEFAULT 0, retry INTEGER NOT NULL DEFAULT 0,
    removed INTEGER NOT NULL DEFAULT 0, UNIQUE(root,name)
  ) STRICT;
  CREATE TABLE IF NOT EXISTS ds_link (
    subscription INTEGER NOT NULL REFERENCES ds_subscription(id), path TEXT NOT NULL, log INTEGER,
    explicit INTEGER NOT NULL DEFAULT 0, acked INTEGER NOT NULL DEFAULT 0, through INTEGER,
    PRIMARY KEY(subscription,path)
  ) WITHOUT ROWID, STRICT;`

export function installSubscriptions(db: Database) {
  db.transaction(() => db.exec(schema)).immediate()
}

export function findSubscription({ db, root }: Context, name: string) {
  return db
    .query<Subscription, [string, string]>('SELECT * FROM ds_subscription WHERE root=? AND name=?')
    .get(root, name)
}

export function subscription(ctx: Context, name: string) {
  const sub = findSubscription(ctx, name)
  if (!sub || sub.removed) fail('NOT_FOUND', 404)
  return sub
}
