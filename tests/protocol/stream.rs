//! Replay, producer and retention behavior.
#![cfg(feature = "alloc")]
use durable_streams::{Append, Error, Format, Offset, Position, Producer, Stream};
use proptest::prelude::*;

fn producer(epoch: u64, seq: u64) -> Producer<'static> {
    Producer::new("uploader", epoch, seq).unwrap()
}

#[test]
fn opaque_positions_are_canonical() {
    assert_eq!("-1".parse::<Position>().unwrap(), Position::Start);
    assert_eq!("now".parse::<Position>().unwrap(), Position::Now);
    for bad in [
        "",
        "0",
        "-2",
        "FFFFFFFFFFFFFFFF",
        "000000000000000F",
        "8000000000000000",
        "00000000000000000",
        "?",
    ] {
        assert!(matches!(bad.parse::<Position>(), Err(Error::InvalidOffset)));
    }
    assert!(Offset::from_index(-1).is_err());
}

#[test]
fn now_is_resolved_once_even_when_data_arrives_before_wait() {
    let mut s = Stream::memory(Format::Binary);
    s.append(Append::data(b"skip")).unwrap();
    let cursor = s.read(Position::Now, 1).unwrap();
    assert!(cursor.should_wait());
    s.append(Append::data(b"keep")).unwrap();
    let catch_up = s.read(Position::After(cursor.next_offset()), 1).unwrap();
    assert_eq!(catch_up.body(), b"keep");
    assert!(catch_up.up_to_date());
    assert!(!catch_up.should_wait());
    s.close().unwrap();
    let eof = s.read(Position::After(catch_up.next_offset()), 1).unwrap();
    assert!(eof.closed() && eof.up_to_date() && !eof.should_wait());
    assert!(s.close().unwrap().duplicate);
}

#[test]
fn gaps_and_old_producers_do_not_change_state() {
    let mut s = Stream::memory(Format::Binary);
    let push = |epoch, seq| Append::data(b".").by(producer(epoch, seq));
    assert!(matches!(s.append(push(0, 1)), Err(Error::InvalidProducer)));
    s.append(push(0, 0)).unwrap();
    assert!(matches!(
        s.append(push(0, 2)),
        Err(Error::Gap {
            expected: 1,
            received: 2
        })
    ));
    s.append(push(0, 1)).unwrap();
    assert!(s.append(push(0, 0)).unwrap().duplicate);
    assert!(matches!(s.append(push(1, 1)), Err(Error::InvalidProducer)));
    s.append(push(1, 0)).unwrap();
    assert!(matches!(
        s.append(push(0, 2)),
        Err(Error::Fenced { current: 1 })
    ));
    assert_eq!(s.read(Position::Start, 50).unwrap().body(), b"...");
    assert!(Producer::new("", 0, 0).is_err());
    assert!(Producer::new("x", 1 << 53, 0).is_err());
    assert!(Producer::new("x", 0, 1 << 53).is_err());
    assert!(Producer::new("x", (1 << 53) - 1, (1 << 53) - 1).is_ok());
}

#[test]
fn close_acknowledges_only_the_closing_batch() {
    let mut s = Stream::memory(Format::Binary);
    let final_write = Append::data(b"done").by(producer(0, 1)).close();
    let old = Append::data(b"begin").by(producer(0, 0));
    s.append(old).unwrap();
    let receipt = s.append(final_write).unwrap();
    assert!(receipt.closed);
    assert!(s.append(final_write).unwrap().duplicate);
    assert!(matches!(s.append(old), Err(Error::Closed { .. })));
    let first = s.read(Position::Start, 1).unwrap();
    assert!(!first.closed() && !first.up_to_date());
    let last = s.read(Position::After(first.next_offset()), 1).unwrap();
    assert!(last.closed() && last.up_to_date());
    assert_eq!(last.body(), b"done");
    assert_eq!(last.next_offset(), receipt.tail);
}

#[test]
fn trimming_preserves_positions_and_retry_history() {
    let mut s = Stream::memory(Format::Binary);
    let write = Append::data(b"x").by(producer(7, 0));
    let first = s.append(write).unwrap().tail;
    let second = s.append(Append::data(b"y")).unwrap().tail;
    s.trim(first).unwrap();
    s.trim(Offset::ZERO).unwrap();
    assert!(s.append(write).unwrap().duplicate);
    assert!(matches!(s.read(Position::Start,10),Err(Error::Expired{earliest}) if earliest==first));
    let page = s.read(Position::After(first), usize::MAX).unwrap();
    assert_eq!(page.body(), b"y");
    assert_eq!(page.next_offset(), second);
    let future = Offset::from_index(3).unwrap();
    assert!(matches!(s.trim(future), Err(Error::InvalidOffset)));
    assert!(matches!(
        s.read(Position::After(future), 1),
        Err(Error::InvalidOffset)
    ));
    assert!(matches!(s.read(Position::Now, 0), Err(Error::InvalidLimit)));
    s.trim(second).unwrap();
    assert_eq!(s.append(Append::data(b"z")).unwrap().tail, future);
}

fn replay(records: Vec<Vec<u8>>, limit: usize) {
    let mut s = Stream::memory(Format::Binary);
    for bytes in &records {
        s.append(Append::data(bytes)).unwrap();
    }
    s.close().unwrap();
    let mut cursor = Position::Start;
    let mut seen = Vec::new();
    loop {
        let page = s.read(cursor, limit).unwrap();
        assert!(page.records().len() <= limit);
        seen.extend_from_slice(page.records());
        assert_eq!(page.next_offset().index(), seen.len() as i64);
        if page.closed() {
            break;
        }
        assert!(!page.records().is_empty());
        cursor = page.next_offset().to_string().parse().unwrap();
    }
    assert_eq!(records, seen);
}

proptest! {
    #[test]
    fn paginated_replay_preserves_data(records in prop::collection::vec(prop::collection::vec(any::<u8>(),1..80),0..40),limit in 1usize..20) {
        replay(records, limit);
    }

    #[test]
    fn wire_order_is_numeric_order(x in 0..=i64::MAX,y in 0..=i64::MAX) {
        let a = Offset::from_index(x).unwrap();
        let b = Offset::from_index(y).unwrap();
        prop_assert_eq!(a.cmp(&b), a.to_string().cmp(&b.to_string()));
        prop_assert_eq!(a.to_string().parse::<Offset>().unwrap(), a);
    }
}

#[test]
fn host_can_plan_without_a_storage_implementation() {
    #![cfg(feature = "alloc")]
    use durable_streams::{AppendPlan, Head};
    let mut head = Head::empty(Format::Binary);
    let wait = head.plan_read(Position::Now, 10).unwrap();
    assert!(wait.should_wait());
    let input = Append::data(b"event").by(producer(2, 0));
    let AppendPlan::Write(batch) = head.plan_append(input, None).unwrap() else {
        panic!("missing write")
    };
    assert_eq!(batch.records(), &[b"event".as_slice()]);
    assert_eq!(head.tail, Offset::ZERO);
    head.tail = batch.tail;
    let retry = head
        .plan_append(input, Some(producer(2, 0).sequence()))
        .unwrap();
    assert!(matches!(retry, AppendPlan::Duplicate(_)));
    let plan = head.plan_read(Position::After(wait.after()), 10).unwrap();
    assert!(!plan.should_wait());
    assert_eq!(plan.count(), 1);
    assert!(matches!(plan.finish(vec![]), Err(Error::Inconsistent)));
    let page = plan.finish(vec![b"event".to_vec()]).unwrap();
    assert_eq!(page.next_offset(), head.tail);
}

#[test]
fn overflow_and_inconsistent_metadata_fail_before_writing() {
    let mut head = durable_streams::Head::empty(Format::Binary);
    head.tail = Offset::from_index(i64::MAX).unwrap();
    assert!(matches!(
        head.plan_append(Append::data(b"x"), None),
        Err(Error::Overflow)
    ));
    head.earliest = head.tail;
    head.tail = Offset::ZERO;
    assert!(matches!(
        head.plan_read(Position::Start, 1),
        Err(Error::Inconsistent)
    ));
}
