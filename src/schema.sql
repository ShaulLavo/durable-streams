CREATE TABLE IF NOT EXISTS ds_log (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  path TEXT UNIQUE NOT NULL,
  mime TEXT NOT NULL,
  earliest INTEGER NOT NULL DEFAULT 0 CHECK (earliest BETWEEN 0 AND tail),
  tail INTEGER NOT NULL DEFAULT 0 CHECK (tail BETWEEN 0 AND 9007199254740991),
  closed INTEGER NOT NULL DEFAULT 0 CHECK (closed IN (0,1)),
  closedBy TEXT CHECK (closedBy IS NULL OR closed),
  lastSeq TEXT,
  ttl INTEGER CHECK (ttl >= 0),
  expires INTEGER,
  parent INTEGER REFERENCES ds_log(id),
  anchor TEXT,
  sub INTEGER NOT NULL DEFAULT 0,
  inherited INTEGER NOT NULL DEFAULT 0 CHECK (inherited BETWEEN 0 AND tail),
  deleted INTEGER NOT NULL DEFAULT 0 CHECK (deleted IN (0,1))
) STRICT;
CREATE INDEX IF NOT EXISTS ds_children ON ds_log(parent) WHERE parent IS NOT NULL;
CREATE INDEX IF NOT EXISTS ds_expiry ON ds_log(expires) WHERE expires IS NOT NULL AND deleted=0;
CREATE TABLE IF NOT EXISTS ds_record (
  stream INTEGER NOT NULL REFERENCES ds_log(id),
  position INTEGER NOT NULL CHECK (position > 0),
  batchEnd INTEGER NOT NULL CHECK (batchEnd >= position),
  body BLOB NOT NULL CHECK (length(body)>0),
  PRIMARY KEY(stream,position)
) WITHOUT ROWID, STRICT;
CREATE TABLE IF NOT EXISTS ds_writer (
  stream INTEGER NOT NULL REFERENCES ds_log(id),
  writer TEXT NOT NULL,
  epoch INTEGER NOT NULL CHECK (epoch BETWEEN 0 AND 9007199254740991),
  seq INTEGER NOT NULL CHECK (seq BETWEEN 0 AND 9007199254740991),
  PRIMARY KEY(stream,writer)
) WITHOUT ROWID, STRICT;

-- A single unsequenced append can insert from the current head in one statement.
-- Batch commits already advanced their head before inserting the records.
CREATE TRIGGER IF NOT EXISTS ds_advance_tail AFTER INSERT ON ds_record
WHEN NEW.position = NEW.batchEnd
BEGIN
  UPDATE ds_log SET tail=NEW.position
  WHERE id=NEW.stream AND tail=NEW.position-1 AND closed=0 AND deleted=0;
END;
