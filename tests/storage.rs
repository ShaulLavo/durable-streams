//! Stream behavior shared by every HTTP and database adapter.
#![cfg(all(feature = "server", feature = "sqlite"))]
use durable_streams::{
    Append, Position, Producer,
    server::{Create, Expiry, Failure, Fork, Limits, Read, Request, Service, Step},
};
use rusqlite::Connection;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
fn memory() -> Result<Service> {
    Ok(Service::new(Connection::open_in_memory()?)?)
}

fn fork(source: &str) -> Fork<'_> {
    Fork {
        source,
        offset: None,
        sub: 0,
    }
}

#[test]
fn byte_budgets_stop_between_records_without_rounding_json() -> Result<()> {
    let mut service = memory()?.with_limits(Limits {
        page_bytes: 4,
        ..Limits::default()
    })?;
    service.transaction(0, |_, streams| {
        streams.create(
            "/log",
            Create {
                content_type: Some("application/json"),
                body: b" [ 9007199254740993, [1], true ] ",
                close: true,
                ..Create::default()
            },
        )?;
        let mut from = Position::Start;
        for expected in ["[9007199254740993]", "[[1]]", "[true]"] {
            let page = streams
                .read(
                    "/log",
                    Read {
                        from,
                        expected_id: None,
                    },
                )?
                .data;
            assert_eq!(page.body(), expected.as_bytes());
            assert_eq!(page.closed(), expected == "[true]");
            assert_eq!(page.up_to_date(), page.closed());
            from = Position::After(page.next_offset());
        }
        Ok(())
    })?;
    Ok(())
}

#[test]
fn only_a_partial_record_is_copied_across_recursive_forks() -> Result<()> {
    let mut service = memory()?.with_limits(Limits {
        records: 2,
        ..Limits::default()
    })?;
    service.transaction(0, |db, s| {
        let parent = s.create(
            "/log",
            Create {
                body: b"abc",
                ..Create::default()
            },
        )?;
        s.append("/log", Append::data(b"def").into())?;
        let offset = parent.tail.to_string();
        s.create(
            "/a",
            Create {
                fork: Some(Fork {
                    source: "/log",
                    offset: Some(&offset),
                    sub: 2,
                }),
                body: b"!",
                ..Create::default()
            },
        )?;
        s.create(
            "/b",
            Create {
                fork: Some(fork("/a")),
                ..Create::default()
            },
        )?;
        s.append("/log", Append::data(b"ignored").into())?;
        let count = || {
            db.query_row("SELECT count(*) FROM ds_record", [], |row| {
                row.get::<_, i64>(0)
            })
        };
        assert_eq!(count()?, 5);
        s.delete("/log")?;
        s.delete("/a")?;
        let part = s.read("/b", Read::default())?.data;
        assert_eq!(part.body(), b"abcde");
        let resume = Read {
            from: Position::After(part.next_offset()),
            expected_id: None,
        };
        assert_eq!(s.read("/b", resume)?.data.body(), b"!");
        s.delete("/b")?;
        assert_eq!(count()?, 0);
        Ok(())
    })?;
    Ok(())
}

#[test]
fn expiry_retains_parents_until_the_last_child_is_collected() -> Result<()> {
    let mut service = memory()?;
    service.transaction(0, |_, s| {
        s.create(
            "/log",
            Create {
                body: b"old",
                expiry: Expiry::Idle(5),
                ..Create::default()
            },
        )?;
        s.create(
            "/child",
            Create {
                fork: Some(fork("/log")),
                expiry: Expiry::Idle(7),
                ..Create::default()
            },
        )?;
        Ok(())
    })?;
    service.transaction(5000, |_, s| {
        assert_eq!(s.collect(10)?, 1);
        assert!(matches!(
            s.metadata("/log"),
            Err(Failure::Rejected { status: 410, .. })
        ));
        assert!(matches!(
            s.create("/log", Create::default()),
            Err(Failure::Rejected { status: 409, .. })
        ));
        Ok(())
    })?;
    service.transaction(7000, |_, s| {
        assert_eq!(s.collect(10)?, 1);
        assert!(s.create("/log", Create::default())?.created);
        assert!(s.read("/log", Read::default())?.data.records().is_empty());
        Ok(())
    })?;
    Ok(())
}

#[test]
fn retries_win_over_ordering_and_rejection_does_not_advance_the_producer() -> Result<()> {
    let mut service = memory()?;
    service.transaction(0, |_, s| {
        s.create("/log", Create::default())?;
        let first = Append::data(b"one")
            .by(Producer::new("editor", 0, 0)?)
            .ordered("2");
        let next = Append::data(b"two").by(Producer::new("editor", 0, 1)?);
        assert!(!s.append("/log", first.into())?.receipt.duplicate);
        assert!(s.append("/log", first.into())?.receipt.duplicate);
        assert!(matches!(
            s.append("/log", next.ordered("10").into()),
            Err(Failure::Rejected { status: 409, .. })
        ));
        assert!(
            !s.append("/log", next.ordered("3").into())?
                .receipt
                .duplicate
        );
        assert_eq!(s.read("/log", Read::default())?.data.records().len(), 2);
        Ok(())
    })?;
    Ok(())
}

#[test]
fn stream_identity_changes_cache_validators_at_the_same_offset() -> Result<()> {
    let mut service = memory()?;
    let get = Request {
        method: "GET",
        path: "/log",
        ..Request::default()
    };
    service.transaction(0, |_, s| {
        s.create(
            "/log",
            Create {
                body: b"old",
                ..Create::default()
            },
        )
    })?;
    let Step::Send(reply) = service.handle(&get, 0)? else {
        panic!("expected response")
    };
    let (_, tag) = reply
        .headers
        .iter()
        .find(|(key, _)| *key == "ETag")
        .ok_or("missing ETag")?;
    service.transaction(1, |_, s| {
        s.delete("/log")?;
        s.create(
            "/log",
            Create {
                body: b"new",
                ..Create::default()
            },
        )
    })?;
    let req = Request {
        headers: &[("If-None-Match", tag)],
        ..get
    };
    let Step::Send(fresh) = service.handle(&req, 2)? else {
        panic!("expected response")
    };
    assert_eq!(fresh.status, 200);
    assert_eq!(fresh.body, b"new");
    Ok(())
}
