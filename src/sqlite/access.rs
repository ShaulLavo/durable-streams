use super::Sqlite;
use crate::{Error, Format, Stream};
use rusqlite::{Connection, Transaction, params};

/// Install the shared stream tables. The caller owns migration boundaries.
pub fn install(db: &Connection) -> Result<(), Error> {
    db.execute_batch(include_str!("../schema.sql"))?;
    Ok(())
}

/// Create or reopen an ordinary stream. A conflicting media type is an error.
pub fn create<'tx, 'db>(
    tx: &'tx mut Transaction<'db>,
    name: &str,
    format: Format,
) -> Result<Stream<Sqlite<'tx, 'db>>, Error> {
    if name.is_empty() {
        return Err(Error::InvalidName);
    }
    tx.execute(
        "INSERT INTO ds_log(path,mime) VALUES (?,?) ON CONFLICT(path) DO NOTHING",
        params![name, format.content_type()],
    )?;
    attach(tx, name, Some(format), None)
}

/// Open a stream in the host transaction. For streams with expiry use [open_at].
pub fn open<'tx, 'db>(
    tx: &'tx mut Transaction<'db>,
    name: &str,
) -> Result<Stream<Sqlite<'tx, 'db>>, Error> {
    attach(tx, name, None, None)
}

/// Open using a fixed Unix timestamp in milliseconds for this transaction.
/// Reads and appends refresh sliding expiry. A metadata read leaves it alone.
pub fn open_at<'tx, 'db>(
    tx: &'tx mut Transaction<'db>,
    name: &str,
    now_ms: i64,
) -> Result<Stream<Sqlite<'tx, 'db>>, Error> {
    attach(tx, name, None, Some(now_ms))
}

fn format(mime: &str, expected: Option<Format>) -> Result<Format, Error> {
    if expected.is_some_and(|f| f.content_type() != mime) {
        return Err(Error::FormatMismatch);
    }
    match mime {
        #[cfg(feature = "json")]
        "application/json" => Ok(Format::Json),
        #[cfg(not(feature = "json"))]
        "application/json" => Err(Error::FormatMismatch),
        _ => Ok(Format::Binary),
    }
}

fn refresh(now: Option<i64>, expires: Option<i64>, ttl: Option<i64>) -> Result<Option<i64>, Error> {
    let Some(deadline) = expires else {
        return Ok(None);
    };
    let now = now.ok_or(Error::ClockRequired)?;
    if deadline <= now {
        return Err(Error::Missing);
    }
    let Some(seconds) = ttl else { return Ok(None) };
    let duration = seconds.checked_mul(1000).ok_or(Error::Overflow)?;
    Ok(Some(now.checked_add(duration).ok_or(Error::Overflow)?))
}

fn attach<'tx, 'db>(
    tx: &'tx mut Transaction<'db>,
    name: &str,
    expected: Option<Format>,
    now: Option<i64>,
) -> Result<Stream<Sqlite<'tx, 'db>>, Error> {
    if name.is_empty() {
        return Err(Error::InvalidName);
    }
    let (id, format, inherited, refresh) = {
        let mut stmt = tx.prepare_cached(
            "SELECT id,mime,inherited,expires,ttl FROM ds_log WHERE path=? AND deleted=0",
        )?;
        let mut rows = stmt.query([name])?;
        let row = rows.next()?.ok_or(Error::Missing)?;
        let mime = row.get_ref(1)?.as_str().map_err(|_| Error::Inconsistent)?;
        (
            row.get(0)?,
            format(mime, expected)?,
            row.get(2)?,
            refresh(now, row.get(3)?, row.get(4)?)?,
        )
    };
    Ok(Stream::new(Sqlite {
        tx,
        id,
        format,
        inherited,
        refresh,
    }))
}
