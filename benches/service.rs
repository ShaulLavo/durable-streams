//! Native SQLite measurements. Each append commits a separate transaction.
use durable_streams::{
    Append, Position,
    server::{Create, Read, Service},
};
use rusqlite::Connection;
use std::{hint::black_box, time::Instant};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const COUNT: usize = 20_000;
const BODY: &str = r#"{"id":42,"text":"example edit"}"#;

fn append(service: &mut Service, path: &str, body: &str, batches: usize) -> Result<()> {
    service.transaction(0, |_, s| {
        s.create(
            path,
            Create {
                content_type: Some("application/json"),
                ..Create::default()
            },
        )
    })?;
    for _ in 0..batches {
        let event = Append::data(black_box(body.as_bytes()));
        black_box(service.transaction(0, |_, s| s.append(path, event.into()))?);
    }
    Ok(())
}

fn replay(service: &mut Service, path: &str) -> Result<usize> {
    let mut from = Position::Start;
    let mut total = 0;
    loop {
        let page = service.transaction(0, |_, s| {
            s.read(
                path,
                Read {
                    from,
                    expected_id: None,
                },
            )
        })?;
        black_box(page.data.body());
        total += page.data.records().len();
        from = Position::After(page.data.next_offset());
        if page.data.up_to_date() {
            return Ok(total);
        }
    }
}

fn report(label: &str, start: Instant) {
    let elapsed = start.elapsed().as_nanos();
    println!("{label}: {} ns/record", elapsed / (COUNT as u128));
}

fn main() -> Result<()> {
    let mut service = Service::new(Connection::open_in_memory()?)?;
    append(&mut service, "/warmup", BODY, 2000)?;
    assert_eq!(replay(&mut service, "/warmup")?, 2000);
    let start = Instant::now();
    append(&mut service, "/one", BODY, COUNT)?;
    report("append and commit", start);
    let start = Instant::now();
    assert_eq!(replay(&mut service, "/one")?, COUNT);
    report("replay and encode", start);
    let batch = format!("[{}]", [BODY; 100].join(","));
    let start = Instant::now();
    append(&mut service, "/many", &batch, COUNT / 100)?;
    report("batch of 100", start);
    assert_eq!(replay(&mut service, "/many")?, COUNT);
    Ok(())
}
