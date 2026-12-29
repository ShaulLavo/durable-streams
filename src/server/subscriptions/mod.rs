//! Durable subscription cursors and worker leases.
//!
//! Install [SCHEMA] alongside the stream tables. Poll [Hub::due] on a timer or
//! after a commit. Prepare each wake in its own transaction and send webhook
//! bytes only after commit. The host owns randomness, private keys and I/O.
use super::{
    Database, Failure, Request, Response, Result, Session,
    db::{Columns, one},
    owned,
};

use alloc::{
    format,
    string::{String, ToString},
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use serde_json::{Value as Json, json};
use sha2::{Digest, Sha256};

mod config;
mod control;
mod dispatch;
mod lease;
mod links;
pub use dispatch::{Delivery, Wake};

/// Optional tables required by the subscription routes.
pub const SCHEMA: &str = include_str!("schema.sql");

/// The host supplies its canonical mount and public signing metadata.
/// Keep private keys out of this object.
#[derive(Debug, Clone, Copy)]
pub struct Mount<'a> {
    /// Absolute public URL of the stream root, ending in a slash.
    pub base_url: &'a str,
    /// Pathname of that root, with leading and trailing slashes.
    pub root: &'a str,
    /// Signing key ID. Required only for webhooks.
    pub key_id: Option<&'a str>,
    /// Public JWK set for current and retained keys.
    pub jwks: &'a str,
    /// Explicit HTTPS endpoints bound to trusted host transports.
    pub destinations: &'a [String],
    /// Permit local HTTP loopback receivers for development only.
    pub allow_local: bool,
}

impl<'a> Mount<'a> {
    /// A mount with pull-wake support and no webhook signing configuration.
    pub fn new(base_url: &'a str, root: &'a str) -> Self {
        Self {
            base_url,
            root,
            key_id: None,
            jwks: r#"{"keys":[]}"#,
            destinations: &[],
            allow_local: false,
        }
    }
}

/// A subscription operation in the current transaction.
pub struct Hub<'a, D: Database + ?Sized> {
    db: &'a D,
    now: i64,
    mount: Mount<'a>,
}

impl<'db, D: Database + ?Sized> Session<'db, D> {
    /// Borrow this session's SQLite connection and fixed timestamp.
    pub fn subscriptions<'a>(&'a self, mount: Mount<'a>) -> Hub<'a, D> {
        Hub {
            db: self.db,
            now: self.now,
            mount,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Webhook,
    Pull,
}

impl Kind {
    fn text(self) -> &'static str {
        match self {
            Self::Webhook => "webhook",
            Self::Pull => "pull-wake",
        }
    }
    fn parse(s: &str) -> Result<Self> {
        match s {
            "webhook" => Ok(Self::Webhook),
            "pull-wake" => Ok(Self::Pull),
            _ => Err(invalid()),
        }
    }
}

struct Subscription {
    id: i64,
    name: String,
    kind: Kind,
    pattern: Option<String>,
    destination: String,
    lease: i64,
    description: Option<String>,
    created: i64,
    config: String,
    generation: i64,
    wake: Option<String>,
    digest: Option<String>,
    holder: Option<String>,
    until: Option<i64>,
    watermark: i64,
    retry: i64,
    removed: bool,
}

fn invalid() -> Failure {
    Failure::bad("INVALID_REQUEST")
}
fn fenced() -> Failure {
    Failure::conflict("FENCED")
}
fn missing() -> Failure {
    Failure::reject(404, "NOT_FOUND")
}

fn digest(value: &str) -> String {
    URL_SAFE_NO_PAD.encode(Sha256::digest(value.as_bytes()))
}

fn string(value: &Json) -> Result<&str> {
    value.as_str().filter(|v| !v.is_empty()).ok_or_else(invalid)
}

fn json_response(status: u16, data: Json) -> Response {
    let mut reply = Response::new(status);
    reply.set("Content-Type", "application/json");
    reply.body = data.to_string().into_bytes();
    reply
}

impl<D: Database + ?Sized> Hub<'_, D> {
    fn find(&self, name: &str) -> Result<Option<Subscription>> {
        let rows = self.db.query(
            "SELECT id,kind,pattern,destination,lease,description,created,config,generation,
             wake,digest,holder,until,watermark,retry,removed FROM ds_subscription
             WHERE root=? AND name=?",
            args![self.mount.root, name],
        )?;
        let Some(row) = one(rows)? else {
            return Ok(None);
        };
        Ok(Some(Subscription {
            id: row.number(0)?,
            name: name.into(),
            kind: Kind::parse(row.text(1)?)?,
            pattern: owned(row.nullable(2)?),
            destination: row.text(3)?.into(),
            lease: row.number(4)?,
            description: owned(row.nullable(5)?),
            created: row.number(6)?,
            config: row.text(7)?.into(),
            generation: row.number(8)?,
            wake: owned(row.nullable(9)?),
            digest: owned(row.nullable(10)?),
            holder: owned(row.nullable(11)?),
            until: row.optional(12)?,
            watermark: row.number(13)?,
            retry: row.number(14)?,
            removed: row.number(15)? != 0,
        }))
    }

    fn get(&self, name: &str) -> Result<Subscription> {
        self.find(name)?.filter(|s| !s.removed).ok_or_else(missing)
    }

    fn absolute(&self, path: &str) -> String {
        format!("{}{path}", self.mount.root)
    }
}
