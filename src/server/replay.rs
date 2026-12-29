//! Bound a page before materializing its payloads. Fetching rows and then
//! checking the byte limit could transfer hundreds of large blobs at once.
use super::{
    Database, Metadata, Result, Row, Session,
    db::{Columns, one},
};
use crate::{Error, Format, Offset};
use alloc::vec::Vec;

const LOCAL: &str = "SELECT position,body,batchEnd FROM ds_record
    WHERE stream=?1 AND position>?2 AND position<=?3 ORDER BY position";

const LENGTHS: &str = "SELECT group_concat(n) FROM (
    SELECT length(body) AS n FROM ds_record
    WHERE stream=?1 AND position>?2 AND position<=?3 ORDER BY position)";

const INHERITED_LENGTHS: &str = concat!(
    include_str!("../chain.sql"),
    "SELECT group_concat(n) FROM (
       SELECT length(r.body) AS n FROM chain c JOIN ds_record r ON r.stream=c.id
       WHERE r.position>max(?2,c.lo) AND r.position<=min(?3,c.hi) ORDER BY r.position)"
);

// JSON contains UTF-8 and no unescaped NUL. Never pass binary payloads through
// SQLite text functions. The length vector preserves every message boundary.
const JSON: &str = "SELECT group_concat(body,'') FROM (
    SELECT body FROM ds_record WHERE stream=?1 AND position>?2 AND position<=?3 ORDER BY position)";

impl<D: Database + ?Sized> Session<'_, D> {
    pub(super) fn range(&self, meta: &Metadata, after: i64, end: i64) -> Result<Vec<Row>> {
        let sql = if after < meta.inherited {
            crate::sqlite_range::INHERITED
        } else {
            LOCAL
        };
        Ok(self.db.query(sql, args![meta.id, after, end])?)
    }

    fn lengths(&self, meta: &Metadata, after: i64, end: i64) -> Result<Vec<usize>> {
        let sql = if after < meta.inherited {
            INHERITED_LENGTHS
        } else {
            LENGTHS
        };
        let row =
            one(self.db.query(sql, args![meta.id, after, end])?)?.ok_or(Error::Inconsistent)?;
        let mut budget = self.limits.page_bytes;
        let mut selected = Vec::new();
        let mut count = 0;
        for raw in row.text(0)?.split(',') {
            let size = raw.parse::<usize>().map_err(|_| Error::Inconsistent)?;
            if size == 0 {
                return Err(Error::Inconsistent.into());
            }
            if (count == 0 || size <= budget) && selected.len() == count {
                selected.push(size);
                budget = budget.saturating_sub(size);
            }
            count += 1;
        }
        if count as i64 != end - after {
            return Err(Error::Inconsistent.into());
        }
        Ok(selected)
    }

    fn joined_json(&self, id: i64, after: i64, lengths: &[usize]) -> Result<Vec<Vec<u8>>> {
        let end = after + lengths.len() as i64;
        let rows = self.db.query(JSON, args![id, after, end])?;
        let row = one(rows)?.ok_or(Error::Inconsistent)?;
        let mut bytes = row.text(0)?.as_bytes();
        let mut records = Vec::with_capacity(lengths.len());
        for &length in lengths {
            let (item, tail) = bytes.split_at_checked(length).ok_or(Error::Inconsistent)?;
            records.push(item.to_vec());
            bytes = tail;
        }
        if !bytes.is_empty() {
            return Err(Error::Inconsistent.into());
        }
        Ok(records)
    }

    pub(super) fn records(
        &self,
        meta: &Metadata,
        after: Offset,
        end: Offset,
    ) -> Result<Vec<Vec<u8>>> {
        let start = after.index();
        if after == end {
            return Ok(Vec::new());
        }
        // A single record always fits a page, even when larger than the budget.
        if end.index() == start + 1 {
            return contiguous(self.range(meta, start, end.index())?, start, 1);
        }
        let lengths = self.lengths(meta, start, end.index())?;
        if meta.head.format == Format::Json && start >= meta.inherited && lengths.len() >= 8 {
            return self.joined_json(meta.id, start, &lengths);
        }
        let rows = self.range(meta, start, start + lengths.len() as i64)?;
        contiguous(rows, start, lengths.len())
    }
}

fn contiguous(rows: Vec<Row>, start: i64, expected: usize) -> Result<Vec<Vec<u8>>> {
    if rows.len() != expected {
        return Err(Error::Inconsistent.into());
    }
    let mut out = Vec::with_capacity(expected);
    for (i, row) in rows.into_iter().enumerate() {
        if row.number(0)? != start + i as i64 + 1 {
            return Err(Error::Inconsistent.into());
        }
        out.push(row.binary(1)?);
    }
    Ok(out)
}
