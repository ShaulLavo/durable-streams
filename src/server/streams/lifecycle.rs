use super::log::{COLUMNS, Metadata};
use crate::server::{
    Database, Failure, Result, Session,
    db::{Columns, one},
    http::wire::media_type,
    name,
};
use crate::{Append, Error, Format, Offset, Position};
use alloc::{format, string::String, vec::Vec};

/// Lifetime requested on creation.
#[derive(Debug, Default, Clone, Copy)]
pub enum Expiry {
    /// Inherit a fork source's policy or keep an ordinary stream indefinitely.
    #[default]
    Inherit,
    /// Sliding idle time in seconds.
    Idle(i64),
    /// Fixed Unix timestamp in milliseconds.
    At(i64),
}

/// Prefix inherited from an existing stream.
#[derive(Debug, Clone, Copy)]
pub struct Fork<'a> {
    /// Source path on the same server.
    pub source: &'a str,
    /// Concrete offset. Omitting it freezes the current source tail.
    pub offset: Option<&'a str>,
    /// Additional bytes or flattened JSON messages.
    pub sub: i64,
}

/// Parameters of an idempotent create, including a possible fork.
#[derive(Default, Debug, Clone, Copy)]
pub struct Create<'a> {
    /// Normalized on creation. Defaults to binary or the fork source type.
    pub content_type: Option<&'a str>,
    /// Optional initial content appended after the inherited prefix.
    pub body: &'a [u8],
    /// Freeze the stream immediately after creation.
    pub close: bool,
    /// Stream lifetime.
    pub expiry: Expiry,
    /// Initial inherited history.
    pub fork: Option<Fork<'a>>,
}

/// Metadata returned by a successful create or re-confirmation.
#[derive(Debug)]
pub struct Created {
    /// True only if this transaction inserted the stream.
    pub created: bool,
    /// Canonical media type.
    pub mime: String,
    /// Position after initial content.
    pub tail: Offset,
    /// Whether the stream was created closed.
    pub closed: bool,
}

pub(super) fn deadline(now: i64, seconds: i64) -> Result<i64> {
    let duration = seconds
        .checked_mul(1000)
        .filter(|&n| n >= 0)
        .ok_or_else(|| Failure::bad("Invalid TTL"))?;
    now.checked_add(duration)
        .filter(|&at| at <= 9_007_199_254_740_991)
        .ok_or_else(|| Failure::bad("TTL out of range"))
}

struct Config<'a> {
    mime: String,
    ttl: Option<i64>,
    expires: Option<i64>,
    parent: Option<i64>,
    anchor: Option<&'a str>,
    sub: i64,
}

impl<'a> Config<'a> {
    fn new(input: Create<'a>, parent: Option<&Metadata>, now: i64) -> Result<Self> {
        let fallback = parent.map_or("application/octet-stream", |m| m.mime.as_str());
        let mime = media_type(input.content_type.unwrap_or(fallback))?;
        if parent.is_some() && mime != fallback {
            return Err(Failure::conflict("Fork type differs from source"));
        }
        let ttl = match input.expiry {
            Expiry::Inherit => parent.and_then(|m| m.ttl),
            Expiry::Idle(seconds) => Some(seconds),
            Expiry::At(_) => None,
        };
        let expires = match (ttl, input.expiry) {
            (Some(seconds), _) => Some(deadline(now, seconds)?),
            (_, Expiry::At(at)) => Some(at),
            _ => parent.and_then(|m| m.expires),
        };
        Ok(Self {
            mime,
            ttl,
            expires,
            parent: parent.map(|m| m.id),
            anchor: input.fork.and_then(|f| f.offset),
            sub: input.fork.map_or(0, |f| f.sub),
        })
    }

    fn confirm(&self, meta: Metadata, closed: bool) -> Result<Created> {
        let expiry = self.ttl == meta.ttl && (self.ttl.is_some() || self.expires == meta.expires);
        let origin = self.parent == meta.parent
            && self.anchor == meta.anchor.as_deref()
            && self.sub == meta.sub;
        if meta.deleted
            || !expiry
            || !origin
            || meta.mime != self.mime
            || meta.head.closed != closed
        {
            return Err(Failure::conflict("Conflicting stream configuration"));
        }
        Ok(Created {
            created: false,
            mime: meta.mime,
            tail: meta.head.tail,
            closed,
        })
    }
}

#[derive(Default)]
struct Prefix {
    inherited: i64,
    partial: Option<Vec<u8>>,
}

fn anchor(parent: &Metadata, fork: Fork<'_>) -> Result<i64> {
    let at = match fork.offset {
        None if fork.sub != 0 => return Err(Failure::bad("Sub-offset requires an anchor")),
        None => return Ok(parent.head.tail.index()),
        Some("0000000000000000_0000000000000000") => Position::Start,
        Some("now") => return Err(Failure::bad("Expected a concrete fork offset")),
        Some(raw) => raw.parse()?,
    };
    Ok(parent.head.resolve(at)?.index())
}

impl<D: Database + ?Sized> Session<'_, D> {
    fn source(&self, fork: Fork<'_>) -> Result<Metadata> {
        let meta = self.find(fork.source)?.ok_or_else(Failure::missing)?;
        if meta.deleted {
            return Err(Failure::conflict("Cannot fork a removed source"));
        }
        if meta.expired(self.now) {
            return Err(Failure::missing());
        }
        if meta.head.earliest != Offset::ZERO {
            return Err(Failure::gone());
        }
        Ok(meta)
    }

    fn prefix(&self, parent: &Metadata, fork: Fork<'_>) -> Result<Prefix> {
        let after = anchor(parent, fork)?;
        let sub = fork.sub;
        if sub == 0 {
            return Ok(Prefix {
                inherited: after,
                partial: None,
            });
        }
        if sub < 0 || after >= parent.head.tail.index() {
            return Err(Failure::bad("Invalid fork boundary"));
        }
        let row = one(self.range(parent, after, after + 1)?)?.ok_or(Error::Inconsistent)?;
        if row.number(0)? != after + 1 {
            return Err(Error::Inconsistent.into());
        }
        if parent.head.format == Format::Json {
            if sub > row.number(2)? - after {
                return Err(Failure::bad("Sub-offset exceeds batch"));
            }
            return Ok(Prefix {
                inherited: after + sub,
                partial: None,
            });
        }
        binary_prefix(row.binary(1)?, after, sub)
    }

    fn initialize(&self, path: &str, cfg: Config<'_>, prefix: Prefix) -> Result<Metadata> {
        let tail = prefix.inherited + i64::from(prefix.partial.is_some());
        let sql = format!(
            "INSERT INTO ds_log(path,mime,tail,ttl,expires,parent,anchor,sub,inherited)
            VALUES(?,?,?,?,?,?,?,?,?) RETURNING {COLUMNS}"
        );
        let rows = self.db.query(
            &sql,
            args![
                path,
                cfg.mime.as_str(),
                tail,
                cfg.ttl,
                cfg.expires,
                cfg.parent,
                cfg.anchor,
                cfg.sub,
                prefix.inherited
            ],
        )?;
        let meta = Metadata::decode(&one(rows)?.ok_or(Error::Inconsistent)?)?;
        if let Some(bytes) = prefix.partial {
            self.insert(meta.id, tail, tail, &bytes)?;
        }
        Ok(meta)
    }

    fn current(&self, path: &str) -> Result<Option<Metadata>> {
        let Some(meta) = self.find(path)? else {
            return Ok(None);
        };
        if meta.deleted || !meta.expired(self.now) {
            return Ok(Some(meta));
        }
        self.remove(meta.id, meta.parent)?;
        self.find(path)
    }

    /// Create, re-confirm or fork a stream in a write transaction.
    pub fn create(&self, path: &str, input: Create<'_>) -> Result<Created> {
        self.body(input.body)?;
        let existing = self.current(name(path)?)?;
        let source = input.fork.map(|f| self.source(f)).transpose()?;
        let config = Config::new(input, source.as_ref(), self.now)?;
        if let Some(meta) = existing {
            return config.confirm(meta, input.close);
        }
        let prefix = match (source, input.fork) {
            (Some(parent), Some(fork)) => self.prefix(&parent, fork)?,
            _ => Prefix::default(),
        };
        let meta = self.initialize(path, config, prefix)?;
        let body = if meta.head.format == Format::Json && empty_array(input.body) {
            &[]
        } else {
            input.body
        };
        let tail = self.initial(&meta, body, input.close)?;
        Ok(Created {
            created: true,
            mime: meta.mime,
            tail,
            closed: input.close,
        })
    }

    fn initial(&self, meta: &Metadata, body: &[u8], close: bool) -> Result<Offset> {
        if body.is_empty() && !close {
            return Ok(meta.head.tail);
        }
        let mut input = Append::data(body);
        input.close = close;
        Ok(self.apply(meta, input)?.receipt.tail)
    }

    /// Delete a stream while retaining history required by descendants.
    pub fn delete(&self, path: &str) -> Result<()> {
        let meta = self.metadata(path)?;
        self.remove(meta.id, meta.parent)
    }

    fn remove(&self, mut id: i64, mut parent: Option<i64>) -> Result<()> {
        loop {
            if !self
                .db
                .query("SELECT 1 FROM ds_log WHERE parent=? LIMIT 1", args![id])?
                .is_empty()
            {
                self.db
                    .query("UPDATE ds_log SET deleted=1 WHERE id=?", args![id])?;
                return Ok(());
            }
            self.db
                .query("DELETE FROM ds_record WHERE stream=?", args![id])?;
            self.db
                .query("DELETE FROM ds_writer WHERE stream=?", args![id])?;
            self.db.query("DELETE FROM ds_log WHERE id=?", args![id])?;
            let Some(next) = parent else { return Ok(()) };
            let rows = self.db.query(
                "SELECT parent FROM ds_log WHERE id=? AND deleted=1",
                args![next],
            )?;
            let Some(row) = one(rows)? else { return Ok(()) };
            parent = row.optional(0)?;
            id = next;
        }
    }

    /// Reclaim at most `limit` expired streams, including any released ancestors.
    pub fn collect(&self, limit: u32) -> Result<usize> {
        let rows = self.db.query(
            "SELECT id,parent FROM ds_log WHERE expires<=? AND deleted=0 ORDER BY expires LIMIT ?",
            args![self.now, i64::from(limit)],
        )?;
        for row in &rows {
            self.remove(row.number(0)?, row.optional(1)?)?;
        }
        Ok(rows.len())
    }
}

fn binary_prefix(mut body: Vec<u8>, after: i64, sub: i64) -> Result<Prefix> {
    let len = usize::try_from(sub).map_err(|_| Failure::bad("Invalid sub-offset"))?;
    if len > body.len() {
        return Err(Failure::bad("Sub-offset exceeds record"));
    }
    if len == body.len() {
        return Ok(Prefix {
            inherited: after + 1,
            partial: None,
        });
    }
    body.truncate(len);
    Ok(Prefix {
        inherited: after,
        partial: Some(body),
    })
}

fn empty_array(body: &[u8]) -> bool {
    body.iter()
        .copied()
        .filter(|b| !matches!(b, b' ' | b'\t' | b'\r' | b'\n'))
        .eq(b"[]".iter().copied())
}
