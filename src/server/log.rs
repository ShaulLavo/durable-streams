use super::{
    Database, Failure, Result, Row, Session,
    db::{Columns, one},
    index, name, owned,
    wire::media_type,
};
use crate::{
    Append, AppendPlan, Batch, Error, Format, Head, Offset, Position, Producer, Receipt, Sequence,
};
use alloc::{
    string::{String, ToString},
    vec,
    vec::Vec,
};

/// Persisted metadata for one stream generation.
#[derive(Debug)]
pub struct Metadata {
    /// Identity is never reused, even when the path is deleted and re-created.
    pub id: i64,
    /// Normalized content type.
    pub mime: String,
    /// Replay and writer state.
    pub head: Head<'static>,
    /// Idle timeout in seconds.
    pub ttl: Option<i64>,
    /// Absolute expiration timestamp in milliseconds.
    pub expires: Option<i64>,
    pub(super) parent: Option<i64>,
    pub(super) anchor: Option<String>,
    pub(super) sub: i64,
    pub(super) inherited: i64,
    pub(super) deleted: bool,
}

pub(super) const COLUMNS: &str =
    "id,mime,tail,closed,closedBy,lastSeq,ttl,expires,parent,anchor,sub,inherited,deleted,earliest";

impl Metadata {
    pub(super) fn decode(row: &Row) -> Result<Self> {
        let mime = row.text(1)?;
        let format = if mime == "application/json" {
            Format::Json
        } else {
            Format::Binary
        };
        let head = Head {
            format,
            tail: index(row.number(2)?)?,
            closed: row.number(3)? != 0,
            closed_by: owned(row.nullable(4)?).map(Into::into),
            last_seq: owned(row.nullable(5)?).map(Into::into),
            earliest: index(row.number(13)?)?,
        };
        head.validate()?;
        Ok(Self {
            id: row.number(0)?,
            mime: mime.into(),
            head,
            ttl: row.optional(6)?,
            expires: row.optional(7)?,
            parent: row.optional(8)?,
            anchor: owned(row.nullable(9)?),
            sub: row.number(10)?,
            inherited: row.number(11)?,
            deleted: row.number(12)? != 0,
        })
    }

    pub(super) fn expired(&self, now: i64) -> bool {
        self.expires.is_some_and(|at| at <= now)
    }

    pub(super) fn deadline(&self, now: i64) -> Result<Option<i64>> {
        let Some(ttl) = self.ttl else {
            return Ok(self.expires);
        };
        Ok(Some(super::lifecycle::deadline(now, ttl)?))
    }
}

/// An application write. The HTTP adapter requires a content type when a body is present.
#[derive(Clone, Copy, Debug)]
pub struct Write<'a> {
    /// Request data and retry identity.
    pub input: Append<'a>,
    /// Optional media type to compare against the stored header.
    pub content_type: Option<&'a str>,
}

impl<'a> From<Append<'a>> for Write<'a> {
    fn from(input: Append<'a>) -> Self {
        Self {
            input,
            content_type: None,
        }
    }
}

/// Result of a write. Publish only after commit.
#[derive(Clone, Copy, Debug)]
pub struct Written {
    /// Current stream position.
    pub receipt: Receipt,
    /// Highest accepted batch for this producer, including on a retry.
    pub producer_seq: Option<u64>,
}

/// A bounded read tied to an optional stream identity.
#[derive(Debug, Clone, Copy, Default)]
pub struct Read {
    /// Inclusive resume boundary.
    pub from: Position,
    /// A live reader stays attached to its original generation.
    pub expected_id: Option<i64>,
}

/// A page ready to encode for a host.
#[derive(Debug)]
pub struct Page {
    /// Stable stream identity.
    pub id: i64,
    /// Original media type.
    pub mime: String,
    /// Start boundary.
    pub after: Offset,
    /// Ordered payload and checkpoint.
    pub data: crate::Page,
}

fn rejection(error: Error) -> Failure {
    let headers = match error {
        Error::Fenced { current } => {
            return Failure::Rejected {
                status: 403,
                message: "Stale producer",
                headers: vec![("Producer-Epoch", current.to_string())],
            };
        }
        Error::Gap { expected, received } => vec![
            ("Producer-Expected-Seq", expected.to_string()),
            ("Producer-Received-Seq", received.to_string()),
        ],
        Error::Closed { tail } => vec![
            ("Stream-Closed", "true".into()),
            ("Stream-Next-Offset", tail.to_string()),
        ],
        other => return other.into(),
    };
    Failure::Rejected {
        status: 409,
        message: "Append conflict",
        headers,
    }
}

impl<D: Database + ?Sized> Session<'_, D> {
    pub(super) fn find(&self, path: &str) -> Result<Option<Metadata>> {
        let sql = alloc::format!("SELECT {COLUMNS} FROM ds_log WHERE path=?");
        let row = one(self.db.query(&sql, args![name(path)?])?)?;
        row.as_ref().map(Metadata::decode).transpose()
    }

    /// Look up the current generation without extending its idle timeout.
    pub fn metadata(&self, path: &str) -> Result<Metadata> {
        let head = self.find(path)?.ok_or_else(Failure::missing)?;
        if head.deleted {
            return Err(Failure::gone());
        }
        if head.expired(self.now) {
            return Err(Failure::missing());
        }
        Ok(head)
    }

    fn touch(&self, meta: &Metadata) -> Result<()> {
        if meta.ttl.is_some() {
            self.db.query(
                "UPDATE ds_log SET expires=? WHERE id=?",
                args![meta.deadline(self.now)?, meta.id],
            )?;
        }
        Ok(())
    }

    fn previous(&self, id: i64, writer: Option<Producer<'_>>) -> Result<Option<Sequence>> {
        let Some(writer) = writer else {
            return Ok(None);
        };
        let rows = self.db.query(
            "SELECT epoch,seq FROM ds_writer WHERE stream=? AND writer=?",
            args![id, writer.id()],
        )?;
        let Some(row) = one(rows)? else {
            return Ok(None);
        };
        let epoch = row.number(0)?.try_into().map_err(|_| Error::Inconsistent)?;
        let seq = row.number(1)?.try_into().map_err(|_| Error::Inconsistent)?;
        Ok(Some(Sequence { epoch, seq }))
    }

    pub(super) fn insert(&self, id: i64, position: i64, end: i64, data: &[u8]) -> Result<()> {
        self.db.query(
            "INSERT INTO ds_record(stream,position,batchEnd,body) VALUES (?,?,?,?)",
            args![id, position, end, data],
        )?;
        Ok(())
    }

    fn persist(&self, meta: &Metadata, batch: &Batch<'_>) -> Result<()> {
        let tail = batch.tail.index();
        let by = batch.producer.filter(|_| batch.close).map(Producer::id);
        let rows = self.db.query(
            "UPDATE ds_log SET tail=?, closed=?, closedBy=?, lastSeq=coalesce(?,lastSeq), expires=?
            WHERE id=? AND tail=? AND closed=0 AND deleted=0 RETURNING id",
            args![
                tail,
                batch.close,
                by,
                batch.seq,
                meta.deadline(self.now)?,
                meta.id,
                batch.previous.index()
            ],
        )?;
        one(rows)?.ok_or(Error::Inconsistent)?;
        for (i, record) in batch.records().iter().enumerate() {
            let position = batch.previous.advance(i + 1)?;
            self.insert(meta.id, position.index(), tail, record)?;
        }
        if let Some(p) = batch.producer {
            let epoch = i64::try_from(p.sequence.epoch).map_err(|_| Error::InvalidProducer)?;
            let seq = i64::try_from(p.sequence.seq).map_err(|_| Error::InvalidProducer)?;
            self.db.query(
                "INSERT INTO ds_writer(stream,writer,epoch,seq) VALUES(?,?,?,?)
               ON CONFLICT(stream,writer) DO UPDATE SET epoch=excluded.epoch,seq=excluded.seq",
                args![meta.id, p.id(), epoch, seq],
            )?;
        }
        Ok(())
    }

    // With no writer state or TTL, SQLite can append and advance the head
    // in one call. A failed guard falls back to the full protocol decision.
    fn single(&self, path: &str, input: Append<'_>, mime: Option<&str>) -> Result<Option<Written>> {
        if input.close || input.producer.is_some() || input.seq.is_some() || input.body.is_empty() {
            return Ok(None);
        }
        let scalar = whole_json(input.body, mime);
        let rows = self.db.query(
            "INSERT INTO ds_record(stream,position,batchEnd,body)
             SELECT id,tail+1,tail+1,?1 FROM ds_log
             WHERE path=?2 AND closed=0 AND deleted=0 AND expires IS NULL
               AND (?3 IS NULL OR mime=?3) AND (mime!='application/json' OR ?4)
             RETURNING position",
            args![input.body, name(path)?, mime, scalar],
        )?;
        let Some(row) = one(rows)? else {
            return Ok(None);
        };
        let tail = index(row.number(0)?)?;
        Ok(Some(Written {
            receipt: Receipt {
                tail,
                closed: false,
                duplicate: false,
            },
            producer_seq: None,
        }))
    }

    /// Append atomically in the supplied write transaction.
    pub fn append(&self, path: &str, request: Write<'_>) -> Result<Written> {
        self.body(request.input.body)?;
        let mime = request
            .content_type
            .filter(|_| !request.input.body.is_empty())
            .map(media_type)
            .transpose()?;
        if let Some(done) = self.single(path, request.input, mime.as_deref())? {
            return Ok(done);
        }
        let meta = self.metadata(path)?;
        if mime.is_some_and(|mime| mime != meta.mime) {
            return Err(Failure::conflict("Content type mismatch"));
        }
        self.apply(&meta, request.input)
    }

    pub(super) fn apply(&self, meta: &Metadata, input: Append<'_>) -> Result<Written> {
        let prior = self.previous(meta.id, input.producer)?;
        let decision = meta.head.plan_append(input, prior).map_err(rejection)?;
        let AppendPlan::Write(batch) = decision else {
            self.touch(meta)?;
            return Ok(Written {
                receipt: Receipt {
                    tail: meta.head.tail,
                    duplicate: true,
                    closed: meta.head.closed,
                },
                producer_seq: prior.map(|p| p.seq),
            });
        };
        self.persist(meta, &batch)?;
        Ok(Written {
            receipt: batch.receipt(),
            producer_seq: input.producer.map(|p| p.sequence.seq),
        })
    }

    pub(super) fn range(&self, meta: &Metadata, after: i64, end: i64) -> Result<Vec<Row>> {
        let sql = if after < meta.inherited {
            include_str!("../inherited.sql")
        } else {
            "SELECT position,body,batchEnd FROM ds_record WHERE stream=?1 AND position>?2 AND position<=?3 ORDER BY position"
        };
        Ok(self.db.query(sql, args![meta.id, after, end])?)
    }

    fn records(&self, meta: &Metadata, after: Offset, end: Offset) -> Result<Vec<Vec<u8>>> {
        let mut records = Vec::new();
        let mut cursor = after.index();
        let mut used = 0;
        while cursor < end.index() {
            let last = end.index().min(cursor.saturating_add(64));
            let rows = self.range(meta, cursor, last)?;
            if rows.len() as i64 != last - cursor {
                return Err(Error::Inconsistent.into());
            }
            if !accumulate(
                rows,
                &mut records,
                &mut cursor,
                &mut used,
                self.limits.page_bytes,
            )? {
                break;
            }
        }
        Ok(records)
    }

    /// Read a consistent page, stopping only at record boundaries.
    pub fn read(&self, path: &str, request: Read) -> Result<Page> {
        let meta = self.metadata(path)?;
        if request.expected_id.is_some_and(|id| id != meta.id) {
            return Err(Failure::gone());
        }
        let mut plan = meta.head.plan_read(request.from, self.limits.records)?;
        let after = plan.after();
        let rows = self.records(&meta, after, plan.next())?;
        if rows.len() < plan.count() {
            plan = meta.head.plan_read(Position::After(after), rows.len())?;
        }
        self.touch(&meta)?;
        Ok(Page {
            id: meta.id,
            mime: meta.mime,
            after,
            data: plan.finish(rows)?,
        })
    }
}

fn accumulate(
    rows: Vec<Row>,
    out: &mut Vec<Vec<u8>>,
    cursor: &mut i64,
    used: &mut usize,
    limit: usize,
) -> Result<bool> {
    for row in rows {
        if row.number(0)? != *cursor + 1 {
            return Err(Error::Inconsistent.into());
        }
        let bytes = row.binary(1)?;
        if !out.is_empty() && bytes.len() > limit.saturating_sub(*used) {
            return Ok(false);
        }
        *used += bytes.len();
        *cursor += 1;
        out.push(bytes);
    }
    Ok(true)
}

fn whole_json(body: &[u8], mime: Option<&str>) -> bool {
    if mime.is_some_and(|m| m != "application/json") || body.first() == Some(&b'[') {
        return false;
    }
    serde_json::from_slice::<&serde_json::value::RawValue>(body)
        .is_ok_and(|value| value.get().len() == body.len())
}
