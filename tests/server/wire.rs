//! Pure request validation. These tests run under Miri without a database driver.
#![cfg(feature = "server")]

use durable_streams::{
    Error,
    server::{Bind, Database, Failure, Request, Row, Session, Step},
};

struct NoIo;

impl Database for NoIo {
    fn query(&self, _: &str, _: &[Bind<'_>]) -> Result<Vec<Row>, Error> {
        panic!("invalid wire input must not reach storage")
    }
}

fn rejected(input: &Request<'_>) {
    let result = Session::new(&NoIo, 0).handle(input);
    assert!(matches!(result, Err(Failure::Rejected { status: 400, .. })));
}

#[test]
fn reject_malformed_lifetimes_and_ambiguous_offsets_before_io() {
    for headers in [
        [
            ("stream-ttl", "2"),
            ("stream-expires-at", "2027-01-01T00:00:00Z"),
        ],
        [("stream-ttl", "+02"), ("content-type", "application/json")],
        [
            ("stream-expires-at", "2026-02-30T00:00:00Z"),
            ("content-type", "text/plain"),
        ],
    ] {
        rejected(&Request {
            method: "PUT",
            path: "/a",
            headers: &headers,
            ..Request::default()
        });
    }
    let query = [("offset", "-1"), ("offset", "now")];
    rejected(&Request {
        method: "GET",
        path: "/a",
        query: &query,
        ..Request::default()
    });
}

#[test]
fn a_partial_producer_tuple_never_reaches_storage() {
    let headers = [
        ("Producer-Seq", "0"),
        ("Producer-Epoch", "1"),
        ("Content-Type", "application/json"),
    ];
    rejected(&Request {
        method: "POST",
        path: "/a",
        headers: &headers,
        body: b"1",
        ..Request::default()
    });
}

#[test]
fn preflight_needs_no_database_access() {
    let request = Request {
        path: "/a",
        method: "OPTIONS",
        ..Request::default()
    };
    let step = Session::new(&NoIo, 0).handle(&request).unwrap();
    let Step::Send(response) = step else {
        panic!("must not wait")
    };
    assert_eq!(response.status, 204);
    assert!(
        response
            .headers
            .iter()
            .any(|(name, value)| *name == "Access-Control-Allow-Headers"
                && value.contains("If-None-Match"))
    );
}
