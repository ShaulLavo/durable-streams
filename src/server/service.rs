//! Ready-to-mount service for hosts that prefer Rust to manage SQLite.
use super::{Failure, Follow, Limits, Request, Result, Session, Step};
use crate::{Error, sqlite};
use rusqlite::{Connection, Transaction, TransactionBehavior};

/// An embedded server over an owned SQLite connection. No listener, thread or executor.
///
/// A host can pass requests to [Self::handle] and resume pending reads with
/// [Self::resume]. Use [Session] directly for a caller-owned transaction.
///
/// ```
/// use durable_streams::server::{Request, Service, Step};
/// let mut server = Service::new(rusqlite::Connection::open_in_memory()?)?;
/// let input = Request {
///     method: "PUT",
///     url: "https://example.org/log",
///     path: "/log",
///     body: b"hello",
///     ..Request::default()
/// };
/// let Step::Send(response) = server.handle(&input, 0)? else { unreachable!() };
/// assert_eq!(response.status, 201);
/// # Ok::<(),Box<dyn std::error::Error>>(())
/// ```
pub struct Service {
    db: Connection,
    limits: Limits,
}

impl Service {
    /// Install the schema and retain the supplied connection.
    pub fn new(mut db: Connection) -> core::result::Result<Self, Error> {
        let tx = db.transaction()?;
        sqlite::install(&tx)?;
        tx.commit()?;
        Ok(Self {
            db,
            limits: Limits::default(),
        })
    }

    /// Set per-request budgets.
    pub fn with_limits(mut self, limits: Limits) -> Result<Self> {
        self.limits = limits.validate()?;
        Ok(self)
    }

    /// Run domain writes and stream writes inside one immediate transaction.
    pub fn transaction<T>(
        &mut self,
        now: i64,
        run: impl FnOnce(&Transaction<'_>, &Session<'_, Transaction<'_>>) -> Result<T>,
    ) -> Result<T> {
        self.execute(now, TransactionBehavior::Immediate, run)
    }

    fn execute<T>(
        &mut self,
        now: i64,
        behavior: TransactionBehavior,
        run: impl FnOnce(&Transaction<'_>, &Session<'_, Transaction<'_>>) -> Result<T>,
    ) -> Result<T> {
        let tx = self
            .db
            .transaction_with_behavior(behavior)
            .map_err(Error::from)?;
        let session = Session::new(&tx, now).with_limits(self.limits)?;
        let result = run(&tx, &session)?;
        tx.commit().map_err(Error::from)?;
        Ok(result)
    }

    /// Process a complete HTTP request at a Unix timestamp in milliseconds.
    /// A protocol rejection rolls back and yields a sendable response.
    pub fn handle(&mut self, request: &Request<'_>, now: i64) -> core::result::Result<Step, Error> {
        let read = matches!(request.method, "GET" | "HEAD" | "OPTIONS");
        let behavior = if read {
            TransactionBehavior::Deferred
        } else {
            TransactionBehavior::Immediate
        };
        let step = self.execute(now, behavior, |_, session| session.handle(request));
        finish(step)
    }

    /// Check a pending request in a new transaction. The host decides when the
    /// wait has timed out and passes the same path as the original request.
    pub fn resume(
        &mut self,
        path: &str,
        pending: Follow,
        now: i64,
        timeout: bool,
    ) -> core::result::Result<Step, Error> {
        let step = self.execute(now, TransactionBehavior::Deferred, |_, session| {
            session.resume(path, pending, timeout)
        });
        finish(step)
    }

    /// Return the underlying connection to the host.
    pub fn into_connection(self) -> Connection {
        self.db
    }
}

fn finish(step: Result<Step>) -> core::result::Result<Step, Error> {
    match step {
        Ok(output) => Ok(output),
        Err(error) => error.into_response().map(Step::Send),
    }
}

impl From<rusqlite::Error> for Failure {
    fn from(error: rusqlite::Error) -> Self {
        Self::Store(error.into())
    }
}
