//! Throughput of pure plans.
use durable_streams::{Append, Format, Head, Offset, Position, Producer, Sequence};
use std::{hint::black_box, time::Instant};

fn sample<T>(name: &str, mut run: impl FnMut() -> T) {
    const CALLS: u32 = 1_000_000;
    for _ in 0..10_000 {
        black_box(run());
    }
    let start = Instant::now();
    for _ in 0..CALLS {
        black_box(run());
    }
    let ns = start.elapsed().as_nanos() / u128::from(CALLS);
    println!("{name:<18} {ns:>6} ns/op");
}

fn main() -> Result<(), durable_streams::Error> {
    let mut bytes = Head::empty(Format::Binary);
    bytes.tail = Offset::from_index(1_000_000)?;
    let write = Append::data(b"hello").by(Producer::new("host", 1, 1)?);
    let last = Some(Sequence { epoch: 1, seq: 0 });
    let pos = Position::After(Offset::from_index(55)?);
    sample("read", || black_box(&bytes).plan_read(black_box(pos), 128));
    sample("binary", || {
        black_box(&bytes).plan_append(black_box(write), last)
    });
    let json = Head::empty(Format::Json);
    let note = Append::data(br#"{"note":"abc","revision":43}"#);
    let batch = Append::data(br#"[{"a":1},{"b":2},[3],4]"#);
    sample("json", || {
        black_box(&json).plan_append(black_box(note), None)
    });
    sample("json batch", || {
        black_box(&json).plan_append(black_box(batch), None)
    });
    Ok(())
}
