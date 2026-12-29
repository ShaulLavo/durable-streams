//! The host owns its database, byte arrays and event loop.
//! No JavaScript reference survives a synchronous planning call.
// napi-rs generates registration glue with its own lint scopes.
#![deny(unsafe_code)]

use durable_streams::{
    Append, AppendPlan, Error, Format, Head, Offset, Position, Producer, Sequence,
};
use napi::bindgen_prelude::Uint8ArraySlice;
use napi_derive::napi;

#[napi(object)]
pub struct Writer {
    pub id: String,
    pub epoch: i64,
    pub seq: i64,
}

#[napi(object)]
pub struct Prior {
    pub epoch: i64,
    pub seq: i64,
}

#[napi(object)]
#[derive(Default)]
pub struct WriteState {
    pub initial: bool,
    pub closed: bool,
    pub closed_by: Option<String>,
    pub seq: Option<String>,
    pub last_seq: Option<String>,
    pub close: bool,
    pub producer: Option<Writer>,
    pub prior: Option<Prior>,
}

#[napi(object)]
pub struct Decision {
    pub status: u32,
    pub tail: i64,
    pub offset: String,
    pub ranges: Option<Vec<u32>>,
    pub current: Option<i64>,
    pub expected: Option<i64>,
}

fn counter(value: i64) -> Result<u64, Error> {
    u64::try_from(value).map_err(|_| Error::InvalidProducer)
}

impl WriteState {
    fn append<'a>(&'a self, body: &'a [u8]) -> Result<Append<'a>, Error> {
        let producer = self
            .producer
            .as_ref()
            .map(|p| Producer::new(&p.id, counter(p.epoch)?, counter(p.seq)?))
            .transpose()?;
        Ok(Append {
            body,
            seq: self.seq.as_deref(),
            close: self.close,
            producer,
        })
    }

    fn previous(&self) -> Result<Option<Sequence>, Error> {
        let Some(p) = &self.prior else {
            return Ok(None);
        };
        Ok(Some(Sequence {
            epoch: counter(p.epoch)?,
            seq: counter(p.seq)?,
        }))
    }
}

impl Decision {
    fn at(status: u32, tail: Offset) -> Self {
        Self {
            status,
            tail: tail.index(),
            offset: tail.to_string(),
            ranges: None,
            current: None,
            expected: None,
        }
    }

    fn rejected(error: Error, tail: Offset) -> Self {
        let mut result = Self::at(400, tail);
        match error {
            Error::SequenceConflict | Error::Closed { .. } => result.status = 409,
            Error::Fenced { current } => {
                result.status = 403;
                result.current = i64::try_from(current).ok();
            }
            Error::Gap { expected, .. } => {
                result.status = 409;
                result.expected = i64::try_from(expected).ok();
            }
            _ => {}
        }
        result
    }
}

// Borrow the input buffer once. JS binds these spans directly to SQLite.
// The common case (one entire record) needs no range list or payload copy.
fn spans(input: &[u8], records: &[&[u8]]) -> Result<Option<Vec<u32>>, Error> {
    if records.is_empty() || (records.len() == 1 && records[0].len() == input.len()) {
        return Ok(None);
    }
    let mut spans = Vec::with_capacity(records.len() * 2);
    for record in records {
        let range = input.subslice_range(record).ok_or(Error::Inconsistent)?;
        spans.push(u32::try_from(range.start).map_err(|_| Error::Overflow)?);
        spans.push(u32::try_from(range.end).map_err(|_| Error::Overflow)?);
    }
    Ok(Some(spans))
}

fn plan(body: &[u8], state: &WriteState, tail: Offset, json: bool) -> Result<Decision, Error> {
    let format = if json { Format::Json } else { Format::Binary };
    let head = Head {
        tail,
        closed: state.closed,
        closed_by: state.closed_by.as_deref().map(Into::into),
        last_seq: state.last_seq.as_deref().map(Into::into),
        ..Head::empty(format)
    };
    let change = match head.plan_append(state.append(body)?, state.previous()?) {
        Err(Error::EmptyBatch) if state.initial => return Ok(Decision::at(200, tail)),
        result => result?,
    };
    let AppendPlan::Write(batch) = change else {
        return Ok(Decision::at(204, tail));
    };
    let mut result = Decision::at(200, batch.tail);
    result.ranges = spans(body, batch.records())?;
    Ok(result)
}

#[napi]
pub fn plan_append(
    body: Uint8ArraySlice<'_>,
    tail: i64,
    json: bool,
    state: Option<WriteState>,
) -> napi::Result<Decision> {
    let tail = Offset::from_index(tail).map_err(invalid)?;
    let state = state.unwrap_or_default();
    Ok(plan(&body, &state, tail, json).unwrap_or_else(|e| Decision::rejected(e, tail)))
}

fn invalid(error: Error) -> napi::Error {
    napi::Error::new(napi::Status::InvalidArg, error.to_string())
}

#[napi(object)]
pub struct Selection {
    pub after: i64,
    pub count: u32,
    pub next: String,
    pub up_to_date: bool,
    pub closed: bool,
}

#[napi]
pub fn plan_read(
    tail: i64,
    closed: bool,
    offset: String,
    limit: u32,
) -> napi::Result<Option<Selection>> {
    let mut head = Head::empty(Format::Binary);
    head.tail = Offset::from_index(tail).map_err(invalid)?;
    head.closed = closed;
    let selection = offset
        .parse::<Position>()
        .and_then(|from| head.plan_read(from, limit as usize));
    let range = match selection {
        Err(Error::InvalidOffset) => return Ok(None),
        other => other.map_err(invalid)?,
    };
    let count = u32::try_from(range.count()).map_err(|_| invalid(Error::Overflow))?;
    Ok(Some(Selection {
        after: range.after().index(),
        count,
        next: range.next().to_string(),
        up_to_date: range.up_to_date(),
        closed: range.closed(),
    }))
}

#[napi]
pub fn wire_offset(index: i64) -> napi::Result<String> {
    Ok(Offset::from_index(index).map_err(invalid)?.to_string())
}
