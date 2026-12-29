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
  ) WITHOUT ROWID, STRICT;
