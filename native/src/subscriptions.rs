use crate::{
    db::{Query, Sql},
    response::{Outgoing, Rejected, reply},
};
use durable_streams::server::{
    Request, Session,
    subscriptions::{Mount, SCHEMA, Wake},
};
use napi::bindgen_prelude::{Either, Either3, Null, Uint8ArraySlice};
use napi_derive::napi;

#[napi(object)]
pub struct Root {
    pub base_url: String,
    pub root: String,
    pub key_id: Option<String>,
    pub jwks: String,
    pub destinations: Vec<String>,
    pub allow_local: bool,
}

impl Root {
    fn mount(&self) -> Mount<'_> {
        Mount {
            base_url: &self.base_url,
            root: &self.root,
            key_id: self.key_id.as_deref(),
            jwks: &self.jwks,
            destinations: &self.destinations,
            allow_local: self.allow_local,
        }
    }
}

#[napi]
pub fn subscription_schema() -> &'static str {
    SCHEMA
}

#[napi(object)]
pub struct Control {
    pub method: String,
    pub path: String,
    pub authorization: String,
    pub token: String,
}

#[napi]
pub fn control(
    query: Query<'_>,
    root: Root,
    now: i64,
    call: Control,
    body: Uint8ArraySlice<'_>,
) -> napi::Result<Outgoing> {
    let db = Sql(query);
    let session = Session::new(&db, now);
    let hub = session.subscriptions(root.mount());
    let payload = body.to_vec();
    let request = Request {
        method: &call.method,
        path: &call.path,
        body: &payload,
        headers: &[("authorization", &call.authorization)],
        ..Request::default()
    };
    let result = match hub.control(&request, &call.token) {
        Ok(value) => value,
        Err(error) => error
            .into_control_response()
            .map_err(|e| napi::Error::from_reason(e.to_string()))?,
    };
    Ok(result.into())
}

#[napi]
pub fn due(query: Query<'_>, root: Root, now: i64) -> napi::Result<Either<Vec<String>, Rejected>> {
    let db = Sql(query);
    reply(Session::new(&db, now).subscriptions(root.mount()).due())
}

#[napi(object)]
pub struct Push {
    pub url: String,
    pub body: String,
    pub timeout: i64,
}

#[napi(object)]
pub struct Pull {
    pub stream: String,
}

type Job = Either3<Null, Push, Pull>;
#[napi]
pub fn prepare(
    query: Query<'_>,
    root: Root,
    now: i64,
    name: String,
    wake: String,
    token: String,
) -> napi::Result<Either<Job, Rejected>> {
    let db = Sql(query);
    let session = Session::new(&db, now);
    let hub = session.subscriptions(root.mount());
    let job = hub.prepare(&name, &wake, &token).map(|work| match work {
        None => Job::A(Null),
        Some(Wake::Webhook(delivery)) => Job::B(Push {
            url: delivery.url,
            body: delivery.body,
            timeout: delivery.timeout,
        }),
        Some(Wake::Pull(stream)) => Job::C(Pull { stream }),
    });
    reply(job)
}

#[napi]
pub fn settle(
    query: Query<'_>,
    root: Root,
    now: i64,
    name: String,
    wake: String,
    jitter: Option<u16>,
) -> napi::Result<Either<bool, Rejected>> {
    let db = Sql(query);
    let session = Session::new(&db, now);
    let hub = session.subscriptions(root.mount());
    let result = match jitter {
        None => hub.completed(&name, &wake),
        Some(random) => hub.failed(&name, &wake, random),
    };
    reply(result.map(|()| true))
}
