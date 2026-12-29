//! Direct application commands use the same session as HTTP requests.
use crate::{
    Settings,
    db::{Query, Sql},
    response::{Rejected, reply},
};
use durable_streams::{
    Append, Position, Producer,
    server::{self, Create, Expiry, Failure, Fork, Read, Write},
};
use napi::bindgen_prelude::{Either, Uint8Array, Uint8ArraySlice, Uint32Array};
use napi_derive::napi;

fn integer(value: f64) -> server::Result<i64> {
    if !(0.0..=9_007_199_254_740_991.0).contains(&value) || value.fract() != 0.0 {
        return Err(durable_streams::Error::InvalidProducer.into());
    }
    Ok(value as i64)
}

#[napi(object)]
pub struct Source {
    pub from: String,
    pub offset: Option<String>,
    pub sub_offset: Option<f64>,
}

impl Source {
    fn fork(&self) -> server::Result<Fork<'_>> {
        Ok(Fork {
            source: &self.from,
            offset: self.offset.as_deref(),
            sub: integer(self.sub_offset.unwrap_or(0.0))?,
        })
    }
}

#[napi(object)]
pub struct Creation {
    pub content_type: Option<String>,
    pub close: Option<bool>,
    pub ttl: Option<f64>,
    pub expires_at: Option<String>,
    pub fork: Option<Source>,
}

impl Creation {
    fn input<'a>(&'a self, body: &'a [u8]) -> server::Result<Create<'a>> {
        let ttl = self.ttl.map(integer).transpose()?;
        Ok(Create {
            body,
            content_type: self.content_type.as_deref(),
            close: self.close.unwrap_or(false),
            expiry: Expiry::from_fields(ttl, self.expires_at.as_deref())?,
            fork: self.fork.as_ref().map(Source::fork).transpose()?,
        })
    }
}

#[napi(object)]
pub struct Created {
    pub created: bool,
    pub closed: bool,
    pub content_type: String,
    pub offset: String,
}

#[napi]
pub fn create(
    query: Query<'_>,
    settings: Settings,
    path: String,
    options: Creation,
    body: Uint8ArraySlice<'_>,
) -> napi::Result<Either<Created, Rejected>> {
    let db = Sql(query);
    let session = settings.session(&db)?;
    let data = body.to_vec();
    let result = options
        .input(&data)
        .and_then(|input| session.create(&path, input));
    reply(result.map(|item| Created {
        created: item.created,
        closed: item.closed,
        content_type: item.mime,
        offset: item.tail.to_string(),
    }))
}

#[napi(object)]
pub struct Writer {
    pub id: String,
    pub epoch: f64,
    pub seq: f64,
}

impl Writer {
    fn checked(&self) -> server::Result<Producer<'_>> {
        Ok(Producer::new(
            &self.id,
            integer(self.epoch)? as u64,
            integer(self.seq)? as u64,
        )?)
    }
}

#[napi(object)]
pub struct Options {
    pub producer: Option<Writer>,
    pub seq: Option<String>,
    pub content_type: Option<String>,
    pub close: Option<bool>,
}

impl Options {
    fn write<'a>(&'a self, body: &'a [u8]) -> server::Result<Write<'a>> {
        let input = Append {
            body,
            producer: self.producer.as_ref().map(Writer::checked).transpose()?,
            seq: self.seq.as_deref(),
            close: self.close.unwrap_or(false),
        };
        Ok(Write {
            input,
            content_type: self.content_type.as_deref(),
        })
    }
}

#[napi(object)]
pub struct Saved {
    pub closed: bool,
    pub duplicate: bool,
    pub offset: String,
    pub producer_seq: Option<i64>,
}

#[napi]
pub fn append(
    query: Query<'_>,
    settings: Settings,
    path: String,
    options: Options,
    body: Uint8ArraySlice<'_>,
) -> napi::Result<Either<Saved, Rejected>> {
    let db = Sql(query);
    let session = settings.session(&db)?;
    let data = body.to_vec();
    let result = options
        .write(&data)
        .and_then(|input| session.append(&path, input));
    reply(result.map(|item| Saved {
        closed: item.receipt.closed,
        duplicate: item.receipt.duplicate,
        offset: item.receipt.tail.to_string(),
        producer_seq: item.producer_seq.and_then(|n| i64::try_from(n).ok()),
    }))
}

#[napi(object)]
pub struct Page {
    pub id: i64,
    pub content_type: String,
    pub after: i64,
    pub body: Uint8Array,
    pub bounds: Uint32Array,
    pub next: String,
    pub closed: bool,
    pub up_to_date: bool,
}

impl TryFrom<server::Page> for Page {
    type Error = Failure;
    fn try_from(p: server::Page) -> server::Result<Self> {
        let json = usize::from(p.data.format() == durable_streams::Format::Json);
        let mut start = json;
        let mut bounds = Vec::with_capacity(p.data.records().len() * 2);
        for item in p.data.records() {
            let end = start + item.len();
            bounds.push(u32::try_from(start).map_err(|_| durable_streams::Error::Overflow)?);
            bounds.push(u32::try_from(end).map_err(|_| durable_streams::Error::Overflow)?);
            start = end + json;
        }
        Ok(Self {
            id: p.id,
            content_type: p.mime,
            after: p.after.index(),
            next: p.data.next_offset().to_string(),
            closed: p.data.closed(),
            up_to_date: p.data.up_to_date(),
            body: p.data.body().into(),
            bounds: bounds.into(),
        })
    }
}

#[napi]
pub fn read(
    query: Query<'_>,
    settings: Settings,
    path: String,
    offset: String,
) -> napi::Result<Either<Page, Rejected>> {
    let db = Sql(query);
    let session = settings.session(&db)?;
    let result = offset
        .parse::<Position>()
        .map_err(Failure::from)
        .and_then(|from| {
            session.read(
                &path,
                Read {
                    from,
                    expected_id: None,
                },
            )
        });
    reply(result.and_then(Page::try_from))
}

#[napi]
pub fn remove(
    query: Query<'_>,
    settings: Settings,
    path: String,
) -> napi::Result<Either<bool, Rejected>> {
    let db = Sql(query);
    reply(settings.session(&db)?.delete(&path).map(|()| true))
}

#[napi]
pub fn collect(
    query: Query<'_>,
    settings: Settings,
    limit: u32,
) -> napi::Result<Either<u32, Rejected>> {
    let db = Sql(query);
    reply(settings.session(&db)?.collect(limit).map(|n| n as u32))
}
