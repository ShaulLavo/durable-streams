//! Minimal synchronous SQL port. The host supplies a transaction, never a raw handle.
use crate::Error;
use alloc::{string::String, vec::Vec};

/// Borrowed SQL parameter. Every statement uses positional placeholders.
#[derive(Clone, Copy, Debug)]
pub enum Bind<'a> {
    /// SQL NULL.
    Null,
    /// Signed SQLite integer.
    Integer(i64),
    /// UTF-8 text.
    Text(&'a str),
    /// Raw bytes without encoding.
    Blob(&'a [u8]),
}

impl From<i64> for Bind<'_> {
    fn from(value: i64) -> Self {
        Self::Integer(value)
    }
}
impl From<bool> for Bind<'_> {
    fn from(value: bool) -> Self {
        Self::Integer(i64::from(value))
    }
}
impl<'a> From<&'a str> for Bind<'a> {
    fn from(value: &'a str) -> Self {
        Self::Text(value)
    }
}
impl<'a> From<&'a [u8]> for Bind<'a> {
    fn from(value: &'a [u8]) -> Self {
        Self::Blob(value)
    }
}
impl<'a, T: Into<Bind<'a>>> From<Option<T>> for Bind<'a> {
    fn from(value: Option<T>) -> Self {
        value.map_or(Self::Null, Into::into)
    }
}

/// A column returned from a SQL statement.
#[derive(Debug)]
pub enum Value {
    /// SQL NULL.
    Null,
    /// Signed integer.
    Integer(i64),
    /// UTF-8 text.
    Text(String),
    /// Binary record.
    Blob(Vec<u8>),
}

/// Columns in SELECT order. The planner rejects malformed or incomplete results.
pub type Row = Vec<Value>;

/// SQL execution within one caller-owned SQLite transaction.
///
/// Execute the statement and return the rows in order. A successful mutation without
/// RETURNING yields an empty vector. Throwing away rows breaks the offset contract.
pub trait Database {
    /// Bind parameters and execute without starting or committing a transaction.
    fn query(&self, sql: &str, args: &[Bind<'_>]) -> Result<Vec<Row>, Error>;
}

pub(crate) trait Columns {
    fn number(&self, index: usize) -> Result<i64, Error>;
    fn optional(&self, index: usize) -> Result<Option<i64>, Error>;
    fn text(&self, index: usize) -> Result<&str, Error>;
    fn nullable(&self, index: usize) -> Result<Option<&str>, Error>;
    fn binary(self, index: usize) -> Result<Vec<u8>, Error>;
}

impl Columns for Row {
    fn number(&self, i: usize) -> Result<i64, Error> {
        self.optional(i)?.ok_or(Error::Inconsistent)
    }
    fn optional(&self, i: usize) -> Result<Option<i64>, Error> {
        match self.get(i) {
            Some(Value::Null) => Ok(None),
            Some(Value::Integer(n)) => Ok(Some(*n)),
            _ => Err(Error::Inconsistent),
        }
    }
    fn text(&self, i: usize) -> Result<&str, Error> {
        self.nullable(i)?.ok_or(Error::Inconsistent)
    }
    fn nullable(&self, i: usize) -> Result<Option<&str>, Error> {
        match self.get(i) {
            Some(Value::Null) => Ok(None),
            Some(Value::Text(s)) => Ok(Some(s)),
            _ => Err(Error::Inconsistent),
        }
    }
    fn binary(self, i: usize) -> Result<Vec<u8>, Error> {
        match self.into_iter().nth(i) {
            Some(Value::Blob(bytes)) => Ok(bytes),
            _ => Err(Error::Inconsistent),
        }
    }
}

pub(crate) fn one(mut rows: Vec<Row>) -> Result<Option<Row>, Error> {
    if rows.len() > 1 {
        return Err(Error::Inconsistent);
    }
    Ok(rows.pop())
}

#[cfg(feature = "sqlite")]
mod driver;
