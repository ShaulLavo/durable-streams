//! Durable storage tests against actual SQLite transactions.
#![cfg(feature = "sqlite")]

use durable_streams::{Append, Error, Format, Offset, Position, Producer, sqlite};
use rusqlite::{Connection, TransactionBehavior};
use std::{
    path::PathBuf,
    sync::{Arc, Barrier},
    time::Duration,
};
type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

struct FileDb(PathBuf);

impl FileDb {
    fn new() -> Result<Self> {
        let dir = std::env::temp_dir().join(format!(
            "ds-rust-{}-{}",
            std::process::id(),
            std::thread::current().name().unwrap_or("test")
        ));
        std::fs::create_dir(&dir)?;
        let file = Self(dir);
        let db = file.open()?;
        sqlite::install(&db)?;
        db.execute("CREATE TABLE note(id INTEGER PRIMARY KEY, body TEXT)", [])?;
        Ok(file)
    }
    fn open(&self) -> Result<Connection> {
        let db = Connection::open(self.0.join("events.db"))?;
        db.busy_timeout(Duration::from_secs(5))?;
        Ok(db)
    }
}

impl Drop for FileDb {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn outer_rollback_includes_the_event_and_producer_checkpoint() -> Result<()> {
    let file = FileDb::new()?;
    let mut db = file.open()?;
    let batch = Append::data(b"edit").by(Producer::new("client", 0, 0)?);
    let mut tx = db.transaction()?;
    sqlite::create(&mut tx, "A", Format::Binary)?;
    tx.commit()?;
    let mut tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    tx.execute("INSERT INTO note VALUES(42,'text')", [])?;
    sqlite::open(&mut tx, "A")?.append(batch)?;
    tx.rollback()?;
    drop(db);

    let mut db = file.open()?;
    let mut tx = db.transaction()?;
    let count: i64 = tx.query_row("SELECT count(*) FROM note", [], |r| r.get(0))?;
    assert_eq!(count, 0);
    let mut stream = sqlite::open(&mut tx, "A")?;
    assert_eq!(stream.head()?.tail, Offset::ZERO);
    let saved = stream.append(batch)?;
    assert!(!saved.duplicate);
    tx.execute("INSERT INTO note VALUES(42,'text')", [])?;
    tx.commit()?;
    drop(db);

    let mut db = file.open()?;
    let mut tx = db.transaction()?;
    let text: String = tx.query_row("SELECT body FROM note", [], |r| r.get(0))?;
    assert_eq!(text, "text");
    let mut stream = sqlite::open(&mut tx, "A")?;
    assert!(stream.append(batch)?.duplicate);
    let page = stream.read(Position::Start, 10)?;
    assert_eq!(page.body(), b"edit");
    assert_eq!(page.next_offset(), saved.tail);
    Ok(())
}

#[test]
fn persistent_close_retention_and_isolation() -> Result<()> {
    let file = FileDb::new()?;
    let mut db = file.open()?;
    let mut tx = db.transaction()?;
    assert!(matches!(
        sqlite::open(&mut tx, "absent"),
        Err(Error::Missing)
    ));
    assert!(matches!(
        sqlite::create(&mut tx, "", Format::Binary),
        Err(Error::InvalidName)
    ));
    let mut a = sqlite::create(&mut tx, "A", Format::Binary)?;
    let offset = a.append(Append::data(b"obsolete"))?.tail;
    let final_append = Append::data(b"final")
        .by(Producer::new("one", 0, 0)?)
        .close();
    a.append(final_append)?;
    a.trim(offset)?;
    let mut b = sqlite::create(&mut tx, "B", Format::Binary)?;
    b.append(Append::data(b"other").by(Producer::new("one", 0, 0)?))?;
    tx.commit()?;
    drop(db);

    let mut db = file.open()?;
    let mut tx = db.transaction()?;
    let mut a = sqlite::create(&mut tx, "A", Format::Binary)?;
    assert!(a.append(final_append)?.duplicate);
    assert!(matches!(
        a.read(Position::Start, 10),
        Err(Error::Expired { .. })
    ));
    let page = a.read(Position::After(offset), 10)?;
    assert_eq!(page.body(), b"final");
    assert!(page.closed());
    let b = sqlite::open(&mut tx, "B")?;
    assert_eq!(b.read(Position::Start, 10)?.body(), b"other");
    assert!(!b.head()?.closed);
    Ok(())
}

fn concurrent_append(file: Arc<FileDb>, start: Arc<Barrier>) -> bool {
    let mut db = file.open().unwrap();
    start.wait();
    let mut tx = db
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .unwrap();
    let request = Append::data(b"once").by(Producer::new("writer", 0, 0).unwrap());
    let receipt = sqlite::open(&mut tx, "race")
        .unwrap()
        .append(request)
        .unwrap();
    tx.commit().unwrap();
    receipt.duplicate
}

#[test]
fn independent_writers_serialize_the_same_retry() -> Result<()> {
    let file = Arc::new(FileDb::new()?);
    let mut db = file.open()?;
    let mut tx = db.transaction()?;
    sqlite::create(&mut tx, "race", Format::Binary)?;
    tx.commit()?;
    let start = Arc::new(Barrier::new(2));
    let workers = [0, 1].map(|_| {
        let file = Arc::clone(&file);
        let start = Arc::clone(&start);
        std::thread::spawn(move || concurrent_append(file, start))
    });
    let duplicates = workers.map(|worker| worker.join().unwrap());
    assert_ne!(duplicates[0], duplicates[1]);
    let mut tx = db.transaction()?;
    let page = sqlite::open(&mut tx, "race")?.read(Position::Start, 10)?;
    assert_eq!(page.body(), b"once");
    Ok(())
}

#[cfg(feature = "json")]
#[test]
fn sqlite_failure_on_record_two_does_not_partially_commit() -> Result<()> {
    let mut db = Connection::open_in_memory()?;
    sqlite::install(&db)?;
    db.execute_batch("CREATE TRIGGER stop BEFORE INSERT ON ds_record WHEN NEW.position=2 BEGIN SELECT RAISE(ABORT,'injected failure'); END;")?;
    let mut tx = db.transaction()?;
    let mut stream = sqlite::create(&mut tx, "A", Format::Json)?;
    let request = Append::data(b"[1,2]")
        .by(Producer::new("ui", 1, 0)?)
        .close();
    assert!(matches!(stream.append(request), Err(Error::Storage(_))));
    assert_eq!(stream.head()?.tail, Offset::ZERO);
    assert!(!stream.head()?.closed);
    tx.commit()?;

    db.execute("DROP TRIGGER stop", [])?;
    let mut tx = db.transaction()?;
    assert!(matches!(
        sqlite::create(&mut tx, "A", Format::Binary),
        Err(Error::FormatMismatch)
    ));
    let mut stream = sqlite::open(&mut tx, "A")?;
    assert!(!stream.append(request)?.duplicate);
    assert_eq!(stream.read(Position::Start, 10)?.body(), b"[1,2]");
    Ok(())
}

#[test]
fn missing_record_never_advances_a_reader_past_a_gap() -> Result<()> {
    let mut db = Connection::open_in_memory()?;
    sqlite::install(&db)?;
    let mut tx = db.transaction()?;
    let mut stream = sqlite::create(&mut tx, "gap", Format::Binary)?;
    stream.append(Append::data(b"one"))?;
    stream.append(Append::data(b"two"))?;
    tx.execute("DELETE FROM ds_record WHERE position=1", [])?;
    let stream = sqlite::open(&mut tx, "gap")?;
    assert!(matches!(
        stream.read(Position::Start, 1),
        Err(Error::Inconsistent)
    ));
    Ok(())
}
