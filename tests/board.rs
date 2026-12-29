//! A replayable board update in the same transaction as the note.
#![cfg(all(feature = "sqlite", feature = "json"))]
use durable_streams::{Append, Format, Offset, Position, Producer, Receipt, sqlite};
use rusqlite::{Connection, TransactionBehavior};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const BOARD: &str = "boards/engineering";

fn edit(db: &mut Connection, text: &str, writer: Producer<'_>) -> Result<Receipt> {
    let mut tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let event = serde_json::json!({"type":"note.saved","id":42,"body":text}).to_string();
    let mut stream = sqlite::open(&mut tx, BOARD)?;
    let receipt = stream.append(Append::data(event.as_bytes()).by(writer))?;
    // Retrying a committed batch must not repeat the business write either.
    if !receipt.duplicate {
        tx.execute("INSERT OR REPLACE INTO notes VALUES(42, ?1)", [text])?;
    }
    tx.commit()?;
    Ok(receipt)
}

#[test]
fn retrying_a_committed_note_edit_replays_one_event() -> Result<()> {
    let mut db = Connection::open_in_memory()?;
    sqlite::install(&db)?;
    db.execute(
        "CREATE TABLE notes(id INTEGER PRIMARY KEY, body TEXT NOT NULL)",
        [],
    )?;
    let mut tx = db.transaction()?;
    sqlite::create(&mut tx, BOARD, Format::Json)?;
    tx.commit()?;

    let writer = Producer::new("editor", 0, 0)?;
    let receipt = edit(&mut db, "Fix keyboard focus", writer)?;
    let retry = edit(&mut db, "Fix keyboard focus", writer)?;
    assert!(retry.duplicate);

    let mut reader = db.transaction()?;
    let page = sqlite::open(&mut reader, BOARD)?.read(Position::After(Offset::ZERO), 64)?;
    assert_eq!(page.next_offset(), receipt.tail);
    assert_eq!(page.records().len(), 1);
    let replay: serde_json::Value = serde_json::from_slice(&page.body())?;
    assert_eq!(replay[0]["body"], "Fix keyboard focus");
    let saved: String =
        reader.query_row("SELECT body FROM notes WHERE id = 42", [], |row| row.get(0))?;
    assert_eq!(saved, "Fix keyboard focus");
    Ok(())
}
