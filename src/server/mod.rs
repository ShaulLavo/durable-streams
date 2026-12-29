//! Embedded server. Rust owns protocol and storage decisions. The host supplies
//! a transaction, an HTTP transport, and a clock.
use crate::{Error, Offset};
use alloc::{string::String, vec::Vec};
use core::fmt;

macro_rules! args {
    ($($value:expr),* $(,)?) => { &[$(crate::server::Bind::from($value)),*] };
}

mod db;
mod frames;
mod http;
mod lifecycle;
mod log;
mod replay;
#[cfg(feature = "sqlite")]
mod service;
#[cfg(feature = "subscriptions")]
pub mod subscriptions;
mod wire;
pub use db::{Bind, Database, Row, Value};
pub use http::{Follow, Mode, Request, Response, Step};
pub use lifecycle::{Create, Created, Expiry, Fork};
pub use log::{Metadata, Page, Read, Write, Written};
#[cfg(feature = "sqlite")]
pub use service::Service;
pub use wire::Headers;

/// Run these statements once on the same database as the domain tables.
pub const SCHEMA: &str = include_str!("../schema.sql");

/// A protocol rejection or a storage failure. Roll back the caller's transaction
/// before constructing an HTTP response for a failed write.
#[derive(Debug)]
pub enum Failure {
    /// Client-visible error with HTTP status and optional recovery headers.
    Rejected {
        /// HTTP status.
        status: u16,
        /// Safe diagnostic. Database details never cross this boundary.
        message: &'static str,
        /// Extra fields such as the latest producer epoch.
        headers: Headers,
    },
    /// A failed operation on the host database.
    Store(Error),
}

impl fmt::Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Rejected { message, .. } => f.write_str(message),
            Self::Store(error) => error.fmt(f),
        }
    }
}

impl core::error::Error for Failure {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        match self {
            Self::Store(error) => Some(error),
            Self::Rejected { .. } => None,
        }
    }
}

impl Failure {
    fn reject(status: u16, message: &'static str) -> Self {
        Self::Rejected {
            status,
            message,
            headers: Vec::new(),
        }
    }
    fn bad(message: &'static str) -> Self {
        Self::reject(400, message)
    }
    fn conflict(message: &'static str) -> Self {
        Self::reject(409, message)
    }
    fn gone() -> Self {
        Self::reject(410, "Stream removed or position expired")
    }
    fn missing() -> Self {
        Self::reject(404, "Unknown stream")
    }
}

impl From<Error> for Failure {
    fn from(error: Error) -> Self {
        match error {
            Error::InvalidOffset => Self::bad("Invalid offset"),
            Error::Expired { .. } => Self::gone(),
            Error::SequenceConflict => Self::conflict("Stream sequence must increase"),
            Error::EmptyBatch | Error::Json(_) => Self::bad("Invalid append"),
            Error::InvalidProducer => Self::bad("Invalid producer"),
            Error::Missing => Self::missing(),
            other => Self::Store(other),
        }
    }
}

/// Result of a single operation inside a transaction.
pub type Result<T> = core::result::Result<T, Failure>;

/// Limits apply separately to requests and responses.
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    /// Largest entity body accepted by a write.
    pub body_bytes: usize,
    /// A page can exceed this budget by one indivisible first record.
    pub page_bytes: usize,
    /// Maximum records in a page.
    pub records: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            body_bytes: 16 << 20,
            page_bytes: 1 << 20,
            records: 512,
        }
    }
}

/// One request-scoped view of a transaction. Never hold this object across a wait.
pub struct Session<'db, D: Database + ?Sized> {
    db: &'db D,
    now: i64,
    limits: Limits,
}

impl<'db, D: Database + ?Sized> Session<'db, D> {
    /// Supply a fixed Unix timestamp in milliseconds.
    pub fn new(db: &'db D, now: i64) -> Self {
        Self {
            db,
            now,
            limits: Limits::default(),
        }
    }

    /// Override the server's default page and request budgets.
    pub fn with_limits(mut self, limits: Limits) -> Result<Self> {
        self.limits = limits.validate()?;
        Ok(self)
    }

    fn body(&self, data: &[u8]) -> Result<()> {
        if data.len() > self.limits.body_bytes {
            return Err(Failure::reject(413, "Payload too large"));
        }
        Ok(())
    }
}

fn name(path: &str) -> Result<&str> {
    if !path.starts_with('/') || path.contains(['?', '#', '\0']) {
        return Err(Failure::bad("Expected a URL pathname"));
    }
    Ok(path)
}

fn owned(text: Option<&str>) -> Option<String> {
    text.map(String::from)
}
fn index(value: i64) -> Result<Offset> {
    Ok(Offset::from_index(value)?)
}

impl Limits {
    fn validate(self) -> Result<Self> {
        if self.records == 0 || self.page_bytes == 0 || self.body_bytes == 0 {
            return Err(Failure::bad("Invalid limits"));
        }
        Ok(self)
    }
}
