//! Continue a Bun-created stream in a native Rust process.
use durable_streams::{Append, Error, Offset, Position, Producer, sqlite};
use rusqlite::{Connection, TransactionBehavior};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let path = std::env::args_os()
        .nth(1)
        .ok_or("expected a database path")?;
    let mut db = Connection::open(path)?;
    sqlite::install(&db)?;
    let mut tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let mut source = sqlite::open(&mut tx, "/source")?;
    let retry = Append::data(b"true").by(Producer::new("editor", 7, 0)?);
    assert!(source.append(retry)?.duplicate);
    assert!(matches!(
        source.append(Append::data(b"3").ordered("10")),
        Err(Error::SequenceConflict)
    ));
    assert!(matches!(
        source.trim(Offset::from_index(1)?),
        Err(Error::Referenced)
    ));
    source.append(
        Append::data(b"[3,4]")
            .by(Producer::new("editor", 7, 1)?)
            .ordered("3")
            .close(),
    )?;

    let mut fork = sqlite::open(&mut tx, "/branch")?;
    assert_eq!(fork.read(Position::Start, 10)?.body(), b"[1,9]");
    fork.append(Append::data(b"5"))?;
    fork.trim(Offset::from_index(1)?)?;
    let mut timed = sqlite::open_at(&mut tx, "/timed", 4000)?;
    timed.append(Append::data(b"second"))?;
    tx.commit()?;
    Ok(())
}
