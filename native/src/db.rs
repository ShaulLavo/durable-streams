use durable_streams::{
    Error,
    server::{Bind, Database, Row, Value},
};
use napi::bindgen_prelude::{Either4, FnArgs, Function, Null, Uint8Array};

type Cell = Either4<i64, Null, String, Uint8Array>;
pub type Query<'env> = Function<'env, FnArgs<(String, Vec<Cell>)>, Vec<Vec<Cell>>>;
pub struct Sql<'a>(pub Query<'a>);

fn bind(value: &Bind<'_>) -> Cell {
    match value {
        Bind::Integer(n) => Cell::A(*n),
        Bind::Null => Cell::B(Null),
        Bind::Text(s) => Cell::C((*s).into()),
        Bind::Blob(bytes) => Cell::D(bytes.to_vec().into()),
    }
}

fn column(cell: Cell) -> Value {
    match cell {
        Cell::A(n) => Value::Integer(n),
        Cell::B(_) => Value::Null,
        Cell::C(s) => Value::Text(s),
        Cell::D(bytes) => Value::Blob(bytes.to_vec()),
    }
}

impl Database for Sql<'_> {
    fn query(&self, sql: &str, args: &[Bind<'_>]) -> Result<Vec<Row>, Error> {
        let values = args.iter().map(bind).collect::<Vec<_>>();
        let rows = self
            .0
            .call((String::from(sql), values).into())
            .map_err(|e| Error::Storage(e.to_string().into()))?;
        Ok(rows
            .into_iter()
            .map(|row| row.into_iter().map(column).collect())
            .collect())
    }
}
