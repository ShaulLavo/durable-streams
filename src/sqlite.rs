//! SQLite storage using the caller's transaction.
//!
//! Call [install] at migration time. Use [create] or [open] with a transaction
//! from the same connection that writes application data. Use an immediate
//! transaction for writers. Notify readers only after its outer commit.
//!
//! ```
//! use durable_streams::{sqlite, Append, Format};
//! use rusqlite::{Connection, TransactionBehavior};
//! let mut db = Connection::open_in_memory()?;
//! sqlite::install(&db)?;
//! let mut tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
//! let mut stream = sqlite::create(&mut tx, "board/1", Format::Binary)?;
//! let receipt = stream.append(Append::data(b"saved"))?;
//! tx.commit()?;
//! assert_eq!(receipt.tail.index(), 1);
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```
use crate::{Batch, Error, Format, Head, Offset, Sequence, Store};
use alloc::{boxed::Box, string::String, vec::Vec};
use rusqlite::{Connection, OptionalExtension, Transaction, params};

mod access;
pub use access::{create, install, open, open_at};

/// SQLite handle borrowed from a host transaction. No independent connection.
pub struct Sqlite<'tx, 'db> {
    tx: &'tx mut Transaction<'db>,
    id: i64,
    format: Format,
    inherited: i64,
    refresh: Option<i64>,
}

impl Store for Sqlite<'_, '_> {
    fn head(&self) -> Result<Head<'static>, Error> {
        let mut stmt = self.tx.prepare_cached(
            "SELECT earliest,tail,closed,closedBy,lastSeq FROM ds_log WHERE id=? AND deleted=0",
        )?;
        let mut rows = stmt.query([self.id])?;
        let row = rows.next()?.ok_or(Error::Missing)?;
        Ok(Head {
            format: self.format,
            earliest: Offset::from_index(row.get(0)?)?,
            tail: Offset::from_index(row.get(1)?)?,
            closed: row.get(2)?,
            closed_by: row.get::<_, Option<String>>(3)?.map(Into::into),
            last_seq: row.get::<_, Option<String>>(4)?.map(Into::into),
        })
    }

    fn producer(&self, id: &str) -> Result<Option<Sequence>, Error> {
        let mut stmt = self
            .tx
            .prepare_cached("SELECT epoch,seq FROM ds_writer WHERE stream=? AND writer=?")?;
        Ok(stmt
            .query_row(params![self.id, id], decode_sequence)
            .optional()?)
    }

    fn touch(&self) -> Result<(), Error> {
        if let Some(deadline) = self.refresh {
            self.tx.execute(
                "UPDATE ds_log SET expires=? WHERE id=?",
                params![deadline, self.id],
            )?;
        }
        Ok(())
    }

    fn commit(&mut self, batch: Batch<'_>) -> Result<(), Error> {
        let save = self.tx.savepoint()?;
        let by = batch.producer.filter(|_| batch.close).map(|p| p.id);
        let update = "UPDATE ds_log SET tail=?, closed=?, closedBy=?,
            lastSeq=coalesce(?,lastSeq), expires=coalesce(?,expires)
            WHERE id=? AND tail=? AND closed=0 AND deleted=0";
        let changed = save.execute(
            update,
            params![
                batch.tail.index(),
                batch.close,
                by,
                batch.seq,
                self.refresh,
                self.id,
                batch.previous.index(),
            ],
        )?;
        if changed != 1 {
            return Err(Error::Inconsistent);
        }
        insert_records(&save, self.id, &batch)?;
        if let Some(p) = batch.producer {
            save.execute(
                "INSERT INTO ds_writer(stream,writer,epoch,seq) VALUES (?,?,?,?)
                 ON CONFLICT(stream,writer) DO UPDATE SET epoch=excluded.epoch, seq=excluded.seq",
                params![self.id, p.id, p.sequence.epoch, p.sequence.seq],
            )?;
        }
        save.commit()?;
        Ok(())
    }

    fn range(&self, after: Offset, count: usize) -> Result<Vec<Vec<u8>>, Error> {
        let query = if after.index() < self.inherited {
            crate::sqlite_range::INHERITED
        } else {
            "SELECT position,body FROM ds_record WHERE stream=? AND position>? AND position<=? ORDER BY position"
        };
        let mut stmt = self.tx.prepare_cached(query)?;
        let mut rows = stmt.query(params![
            self.id,
            after.index(),
            after.advance(count)?.index()
        ])?;
        let mut out = Vec::new();
        while let Some(row) = rows.next()? {
            let expected = after.advance(out.len() + 1)?;
            out.push(decode_record(row, expected)?);
        }
        Ok(out)
    }

    fn trim(&mut self, through: Offset) -> Result<(), Error> {
        let save = self.tx.savepoint()?;
        let retained: bool = save.query_row(
            "SELECT EXISTS(SELECT 1 FROM ds_log WHERE parent=? AND inherited>0)",
            [self.id],
            |row| row.get(0),
        )?;
        if retained {
            return Err(Error::Referenced);
        }
        let changed = save.execute(
            "UPDATE ds_log SET earliest=?1 WHERE id=?2 AND earliest<=?1 AND tail>=?1",
            params![through.index(), self.id],
        )?;
        if changed != 1 {
            return Err(Error::Inconsistent);
        }
        save.execute(
            "DELETE FROM ds_record WHERE stream=? AND position<=?",
            params![self.id, through.index()],
        )?;
        save.commit()?;
        Ok(())
    }
}

fn decode_record(row: &rusqlite::Row<'_>, expected: Offset) -> Result<Vec<u8>, Error> {
    if row.get::<_, i64>(0)? != expected.index() {
        return Err(Error::Inconsistent);
    }
    Ok(row.get(1)?)
}

fn decode_sequence(row: &rusqlite::Row<'_>) -> rusqlite::Result<Sequence> {
    Ok(Sequence {
        epoch: row.get(0)?,
        seq: row.get(1)?,
    })
}

fn insert_records(db: &Connection, id: i64, batch: &Batch<'_>) -> Result<(), Error> {
    let mut stmt =
        db.prepare_cached("INSERT INTO ds_record(stream,position,batchEnd,body) VALUES (?,?,?,?)")?;
    for (index, bytes) in batch.records().iter().enumerate() {
        let position = batch.previous.advance(index + 1)?;
        stmt.execute(params![id, position.index(), batch.tail.index(), bytes])?;
    }
    Ok(())
}

impl From<rusqlite::Error> for Error {
    fn from(value: rusqlite::Error) -> Self {
        Self::Storage(Box::new(value))
    }
}
