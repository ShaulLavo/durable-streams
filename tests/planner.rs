//! Contract tests shared by bare and allocating hosts.
use durable_streams::{Append, AppendPlan, Error, Format, Head, Offset, Position, Producer};

fn borrowed<'a>(value: impl Into<durable_streams::Text<'a>>) -> durable_streams::Text<'a> {
    value.into()
}

#[test]
fn plans_borrow_exact_payloads_and_replay_to_a_closed_boundary() -> Result<(), Error> {
    let mut head = Head::empty(Format::Binary);
    let body = b"abc";
    let request = Append::data(body).close();
    let AppendPlan::Write(batch) = head.plan_append(request, None)? else {
        panic!("expected write")
    };
    assert!(core::ptr::eq(batch.records()[0], body.as_slice()));
    head.tail = batch.tail;
    head.closed = true;
    let plan = head.plan_read(Position::Start, 1)?;
    assert_eq!(plan.next(), head.tail);
    assert!(plan.closed() && plan.up_to_date());
    assert!(!head.plan_read(Position::Now, 1)?.should_wait());
    Ok(())
}

#[test]
fn ordering_and_fencing_are_independent() -> Result<(), Error> {
    let mut head = Head::empty(Format::Binary);
    head.last_seq = Some(borrowed("2"));
    let producer = Producer::new("worker", 4, 0)?;
    let old = Append::data(b"x").ordered("10").by(producer);
    assert!(matches!(
        head.plan_append(old, None),
        Err(Error::SequenceConflict)
    ));
    assert!(matches!(
        head.plan_append(old, Some(producer.sequence())),
        Ok(AppendPlan::Duplicate(_))
    ));
    assert!(matches!(
        head.plan_append(old.ordered("3"), None),
        Ok(AppendPlan::Write(_))
    ));
    head.closed = true;
    head.closed_by = Some(borrowed(producer.id()));
    let stale = old.by(Producer::new("worker", 3, 0)?);
    assert!(matches!(
        head.plan_append(stale, Some(producer.sequence())),
        Err(Error::Fenced { current: 4 })
    ));
    Ok(())
}

#[test]
fn counters_are_exact_and_rejected_before_state_changes() {
    let max = (1_u64 << 53) - 1;
    assert!(Producer::new("editor", max, max).is_ok());
    assert!(Producer::new(" ", 0, 0).is_err());
    assert!(Producer::new("editor", max + 1, 0).is_err());
    assert!(Producer::new("editor", 0, max + 1).is_err());
    for input in [
        "",
        "000000000000000F",
        "+000000000000001",
        "ffffffffffffffff",
    ] {
        assert!(input.parse::<Offset>().is_err());
    }
}
