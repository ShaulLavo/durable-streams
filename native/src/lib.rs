//! Node-API calls are synchronous. The host keeps the transaction and event loop.
// napi-rs generates registration glue with its own lint scopes.
#![deny(unsafe_code)]

pub mod commands;
mod db;
mod response;
use db::{Query, Sql};
use durable_streams::{
    Offset,
    server::{Limits, Request, Session},
};
use napi::bindgen_prelude::{Either, Uint8ArraySlice};
use napi_derive::napi;
use response::{Checkpoint, Delivery, Rejected, deliver, reply};

#[napi(object)]
pub struct Settings {
    pub now: i64,
    pub max: u32,
    pub records: u32,
    pub bytes: u32,
}

impl Settings {
    fn session<'a, 'db>(&self, db: &'a Sql<'db>) -> napi::Result<Session<'a, Sql<'db>>> {
        let limits = Limits {
            body_bytes: self.max as usize,
            records: self.records as usize,
            page_bytes: self.bytes as usize,
        };
        Session::new(db, self.now)
            .with_limits(limits)
            .map_err(|e| napi::Error::from_reason(e.to_string()))
    }
}

#[napi(object)]
pub struct Incoming {
    pub method: String,
    pub path: String,
    pub url: String,
    pub headers: Vec<Vec<String>>,
    pub query: Vec<Vec<String>>,
}

fn fields(rows: &[Vec<String>]) -> napi::Result<Vec<(&str, &str)>> {
    rows.iter()
        .map(|row| match row.as_slice() {
            [key, value] => Ok((key.as_str(), value.as_str())),
            _ => Err(napi::Error::from_reason("Expected a pair")),
        })
        .collect()
}

#[napi]
pub fn handle(
    query: Query<'_>,
    settings: Settings,
    request: Incoming,
    body: Uint8ArraySlice<'_>,
) -> napi::Result<Either<Delivery, Rejected>> {
    let db = Sql(query);
    let session = settings.session(&db)?;
    // A callback can run JavaScript. Keep the input independent of its buffer.
    let payload = body.to_vec();
    let req = Request {
        method: &request.method,
        path: &request.path,
        url: &request.url,
        headers: &fields(&request.headers)?,
        query: &fields(&request.query)?,
        body: &payload,
    };
    reply(session.handle(&req).map(deliver))
}

#[napi]
pub fn resume(
    query: Query<'_>,
    settings: Settings,
    path: String,
    checkpoint: Checkpoint,
    timeout: bool,
) -> napi::Result<Either<Delivery, Rejected>> {
    let db = Sql(query);
    let session = settings.session(&db)?;
    reply(
        session
            .resume(&path, checkpoint.follow()?, timeout)
            .map(deliver),
    )
}

#[napi]
pub fn schema() -> &'static str {
    durable_streams::server::SCHEMA
}

#[napi]
pub fn wire_offset(index: i64) -> napi::Result<String> {
    Offset::from_index(index)
        .map(|offset| offset.to_string())
        .map_err(|e| napi::Error::from_reason(e.to_string()))
}
