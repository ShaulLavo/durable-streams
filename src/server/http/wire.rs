use crate::server::{Create, Expiry, Failure, Fork, Mode, Request, Result, Write};
use crate::{Append, Position, Producer};
use alloc::{format, string::String, vec, vec::Vec};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};

/// Response header names and their values.
pub type Headers = Vec<(&'static str, String)>;

pub(super) fn headers() -> Headers {
    vec![
        ("X-Content-Type-Options", "nosniff".into()),
        ("Cross-Origin-Resource-Policy", "same-origin".into()),
        (
            "Content-Security-Policy",
            "default-src 'none'; sandbox".into(),
        ),
        ("Cache-Control", "no-store".into()),
    ]
}

pub(in crate::server) fn media_type(raw: &str) -> Result<String> {
    let mime = raw.split(';').next().unwrap_or_default().trim();
    let (kind, sub) = mime
        .split_once('/')
        .ok_or_else(|| Failure::bad("Invalid content type"))?;
    if !token(kind) || !token(sub) {
        return Err(Failure::bad("Invalid content type"));
    }
    Ok(mime.to_ascii_lowercase())
}

fn token(s: &str) -> bool {
    !s.is_empty()
        && s.bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&c))
}

fn decimal(s: &str) -> Result<i64> {
    if s.is_empty() || s.len() > 1 && s.starts_with('0') || !s.bytes().all(|c| c.is_ascii_digit()) {
        return Err(Failure::bad("Invalid decimal"));
    }
    s.parse().map_err(|_| Failure::bad("Counter out of range"))
}

pub(super) fn counter(value: i64) -> Result<u64> {
    u64::try_from(value).map_err(|_| Failure::bad("Negative counter"))
}

fn timestamp(value: &str) -> Result<i64> {
    let date = OffsetDateTime::parse(value, &Rfc3339)
        .map_err(|_| Failure::bad("Invalid expiry timestamp"))?;
    i64::try_from(date.unix_timestamp_nanos().div_euclid(1_000_000))
        .map_err(|_| Failure::bad("Invalid expiry timestamp"))
}

pub(in crate::server) fn rfc3339(ms: i64) -> Result<String> {
    let d = OffsetDateTime::from_unix_timestamp_nanos(i128::from(ms) * 1_000_000)
        .map_err(|_| crate::Error::Inconsistent)?;
    Ok(format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.{:03}Z",
        d.year(),
        u8::from(d.month()),
        d.day(),
        d.hour(),
        d.minute(),
        d.second(),
        d.millisecond()
    ))
}

impl<'a> Request<'a> {
    pub(in crate::server) fn header(&self, key: &str) -> Option<&'a str> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(key))
            .map(|(_, v)| v.trim())
    }

    fn parameter(&self, key: &str) -> Result<Option<&'a str>> {
        let mut found = self.query.iter().filter(|(k, _)| *k == key);
        let value = found.next().map(|(_, v)| *v);
        if found.next().is_some() {
            return Err(Failure::bad("Repeated query parameter"));
        }
        Ok(value)
    }

    fn close(&self) -> Result<bool> {
        match self.header("stream-closed") {
            None => Ok(false),
            Some(v) if v.eq_ignore_ascii_case("true") => Ok(true),
            Some(v) if v.eq_ignore_ascii_case("false") => Ok(false),
            _ => Err(Failure::bad("Invalid closure")),
        }
    }

    fn producer(&self) -> Result<Option<Producer<'a>>> {
        let id = self.header("producer-id");
        let epoch = self.header("producer-epoch");
        let seq = self.header("producer-seq");
        match (id, epoch, seq) {
            (None, None, None) => Ok(None),
            (Some(id), Some(epoch), Some(seq)) => Ok(Some(Producer::new(
                id,
                counter(decimal(epoch)?)?,
                counter(decimal(seq)?)?,
            )?)),
            _ => Err(Failure::bad("Missing producer fields")),
        }
    }

    pub(super) fn write(&self) -> Result<Write<'a>> {
        let content_type = self.header("content-type");
        if content_type.is_none() && !self.body.is_empty() {
            return Err(Failure::bad("Missing content type"));
        }
        let input = Append {
            body: self.body,
            close: self.close()?,
            seq: self.header("stream-seq"),
            producer: self.producer()?,
        };
        Ok(Write {
            input,
            content_type,
        })
    }

    fn fork(&self) -> Result<Option<Fork<'a>>> {
        let offset = self.header("stream-fork-offset");
        let sub = self.header("stream-fork-sub-offset");
        let Some(source) = self.header("stream-forked-from") else {
            if offset.is_some() || sub.is_some() {
                return Err(Failure::bad("Missing fork source"));
            }
            return Ok(None);
        };
        Ok(Some(Fork {
            source,
            offset,
            sub: sub.map(decimal).transpose()?.unwrap_or(0),
        }))
    }

    pub(super) fn create(&self) -> Result<Create<'a>> {
        let expiry = Expiry::from_fields(
            self.header("stream-ttl").map(decimal).transpose()?,
            self.header("stream-expires-at"),
        )?;
        Ok(Create {
            content_type: self.header("content-type"),
            body: self.body,
            close: self.close()?,
            expiry,
            fork: self.fork()?,
        })
    }

    pub(super) fn read_parameters(&self) -> Result<(Position, Mode, Option<u64>)> {
        let mode = match self.parameter("live")? {
            None => Mode::CatchUp,
            Some("sse") => Mode::Events,
            Some("long-poll") => Mode::LongPoll,
            _ => return Err(Failure::bad("Unknown live mode")),
        };
        let offset = self.parameter("offset")?;
        if mode != Mode::CatchUp && offset.is_none() {
            return Err(Failure::bad("Live reads require an offset"));
        }
        let cursor = self.parameter("cursor")?.and_then(|s| s.parse().ok());
        Ok((offset.unwrap_or("-1").parse()?, mode, cursor))
    }
}

impl Expiry {
    /// Parse mutually exclusive TTL seconds and RFC 3339 expiry.
    pub fn from_fields(ttl: Option<i64>, absolute: Option<&str>) -> Result<Self> {
        match (ttl, absolute) {
            (None, None) => Ok(Self::Inherit),
            (Some(seconds), None) => Ok(Self::Idle(seconds)),
            (None, Some(s)) => Ok(Self::At(timestamp(s)?)),
            _ => Err(Failure::bad("Choose TTL or expiry")),
        }
    }
}
