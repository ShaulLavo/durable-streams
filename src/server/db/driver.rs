use super::{Bind, Database, Row, Value};
use crate::Error;
use alloc::{string::String, vec::Vec};
use rusqlite::{
    Transaction, params_from_iter,
    types::{ToSql, ToSqlOutput, ValueRef},
};

impl ToSql for Bind<'_> {
    fn to_sql(&self) -> rusqlite::Result<ToSqlOutput<'_>> {
        let value = match self {
            Self::Null => ValueRef::Null,
            Self::Integer(n) => ValueRef::Integer(*n),
            Self::Text(s) => ValueRef::Text(s.as_bytes()),
            Self::Blob(b) => ValueRef::Blob(b),
        };
        Ok(ToSqlOutput::Borrowed(value))
    }
}

fn decode(value: ValueRef<'_>) -> Result<Value, Error> {
    Ok(match value {
        ValueRef::Null => Value::Null,
        ValueRef::Integer(n) => Value::Integer(n),
        ValueRef::Text(s) => Value::Text(String::from(
            core::str::from_utf8(s).map_err(|_| Error::Inconsistent)?,
        )),
        ValueRef::Blob(b) => Value::Blob(b.to_vec()),
        ValueRef::Real(_) => return Err(Error::Inconsistent),
    })
}

impl Database for Transaction<'_> {
    fn query(&self, sql: &str, args: &[Bind<'_>]) -> Result<Vec<Row>, Error> {
        let mut stmt = self.prepare_cached(sql)?;
        let width = stmt.column_count();
        let mut rows = stmt.query(params_from_iter(args))?;
        let mut output = Vec::new();
        while let Some(row) = rows.next()? {
            let columns = (0..width)
                .map(|i| decode(row.get_ref(i)?))
                .collect::<Result<_, _>>()?;
            output.push(columns);
        }
        Ok(output)
    }
}
