//! The native server runs without JavaScript, a socket, or a background task.
#![cfg(all(feature = "server", feature = "sqlite"))]
use durable_streams::{
    Append, Error, Position,
    server::{Create, Failure, Limits, Read, Request, Response, Service, Step},
};
use rusqlite::Connection;
type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

fn send(step: Step) -> Response {
    let Step::Send(reply) = step else {
        panic!("unexpected wait")
    };
    reply
}

fn call<'a>(method: &'a str, path: &'a str, body: &'a [u8]) -> Request<'a> {
    Request {
        method,
        path,
        url: path,
        body,
        headers: &[("Content-Type", "application/json")],
        ..Request::default()
    }
}

#[test]
fn failed_creation_does_not_leave_a_log() -> Result<()> {
    let mut service = Service::new(Connection::open_in_memory()?)?;
    assert_eq!(
        send(service.handle(&call("PUT", "/a", b"["), 0)?).status,
        400
    );
    assert_eq!(
        send(service.handle(&call("GET", "/a", b""), 0)?).status,
        404
    );
    assert_eq!(
        send(service.handle(&call("PUT", "/a", b"[]"), 0)?).status,
        201
    );
    Ok(())
}

#[test]
fn waits_release_the_connection_and_capture_the_tail_once() -> Result<()> {
    let mut service = Service::new(Connection::open_in_memory()?)?;
    service.handle(&call("PUT", "/a", b"1"), 1)?;
    let query = [("offset", "now"), ("live", "long-poll")];
    let req = Request {
        query: &query,
        ..call("GET", "/a", b"")
    };
    let Step::Wait(wait) = service.handle(&req, 2)? else {
        panic!("request didn't wait")
    };
    assert!(matches!(
        service.resume("/a", wait, 3, false)?,
        Step::Wait(_)
    ));
    service.handle(&call("POST", "/a", b"2"), 4)?;
    assert_eq!(send(service.resume("/a", wait, 5, false)?).body, b"[2]");
    service.handle(&call("DELETE", "/a", b""), 6)?;
    service.handle(&call("PUT", "/a", b"3"), 7)?;
    assert_eq!(send(service.resume("/a", wait, 8, true)?).status, 410);
    Ok(())
}

#[test]
fn one_commit_owns_application_and_protocol_state() -> Result<()> {
    let mut service = Service::new(Connection::open_in_memory()?)?;
    service.transaction(0, |db, streams| {
        db.execute_batch("CREATE TABLE note(text TEXT)")?;
        streams.create("/a", Create::default())?;
        Ok(())
    })?;
    let failed: std::result::Result<(), Failure> = service.transaction(1, |db, streams| {
        db.execute("INSERT INTO note VALUES('discard')", [])?;
        streams.append("/a", Append::data(b"discard").into())?;
        Err(Error::Inconsistent.into())
    });
    assert!(failed.is_err());
    service.transaction(2, |db, streams| {
        let count: i64 = db.query_row("SELECT count(*) FROM note", [], |r| r.get(0))?;
        assert_eq!(count, 0);
        assert!(
            streams
                .read("/a", Read::default())?
                .data
                .records()
                .is_empty()
        );
        Ok(())
    })?;
    Ok(())
}

#[test]
fn rust_replays_inherited_json_pages_then_emits_terminal_sse() -> Result<()> {
    let mut service = Service::new(Connection::open_in_memory()?)?.with_limits(Limits {
        records: 2,
        ..Limits::default()
    })?;
    service.handle(&call("PUT", "/a", b"[1,2,3]"), 0)?;
    let fork = Request {
        headers: &[
            ("Stream-Forked-From", "/a"),
            ("Stream-Fork-Offset", "-1"),
            ("Stream-Fork-Sub-Offset", "2"),
            ("Stream-Closed", "true"),
        ],
        ..call("PUT", "/b", b"4")
    };
    assert_eq!(send(service.handle(&fork, 0)?).status, 201);
    service.handle(&call("DELETE", "/a", b""), 1)?;
    let query = [("offset", "-1"), ("live", "sse")];
    let start = send(service.handle(
        &Request {
            query: &query,
            ..call("GET", "/b", b"")
        },
        1,
    )?);
    assert!(String::from_utf8(start.body)?.contains("data:[1,2]"));
    let last =
        send(service.resume("/b", start.follow.ok_or("expected continuation")?, 2, false)?);
    assert!(last.follow.is_none());
    let text = String::from_utf8(last.body)?;
    assert!(text.contains("data:[4]") && text.contains("\"streamClosed\":true"));
    Ok(())
}

#[test]
fn time_limited_streams_obey_the_request_clock() -> Result<()> {
    let mut service = Service::new(Connection::open_in_memory()?)?;
    service.handle(
        &Request {
            headers: &[("Stream-TTL", "2")],
            ..call("PUT", "/a", b"hi")
        },
        0,
    )?;
    service.transaction(1500, |_, session| {
        let page = session.read(
            "/a",
            Read {
                from: Position::Now,
                expected_id: None,
            },
        )?;
        assert_eq!(page.data.next_offset().index(), 1);
        Ok(())
    })?;
    assert_eq!(
        send(service.handle(&call("HEAD", "/a", b""), 2400)?).status,
        200
    );
    assert_eq!(
        send(service.handle(&call("GET", "/a", b""), 3600)?).status,
        404
    );
    Ok(())
}

#[test]
fn scalar_inserts_never_bypass_media_type_or_json_validation() -> Result<()> {
    let mut service = Service::new(Connection::open_in_memory()?)?;
    service.handle(&call("PUT", "/a", b""), 0)?;
    let bad = Request {
        headers: &[("Content-Type", "text/plain")],
        ..call("POST", "/a", b"1")
    };
    assert_eq!(send(service.handle(&bad, 0)?).status, 409);
    assert_eq!(
        send(service.handle(&call("POST", "/a", b"1!"), 0)?).status,
        400
    );
    for payload in ["1", " 2 ", "[3,4]"] {
        let result = send(service.handle(&call("POST", "/a", payload.as_bytes()), 0)?);
        assert_eq!(result.status, 204);
    }
    let page = send(service.handle(&call("GET", "/a", b""), 0)?);
    assert_eq!(page.body, b"[1,2,3,4]");
    Ok(())
}
