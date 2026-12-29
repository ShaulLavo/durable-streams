use super::{Columns, Database, Failure, Hub, Json, Kind, Result, Subscription, json, one};
use crate::Offset;
use alloc::{
    string::{String, ToString},
    vec::Vec,
};

pub(super) struct Link {
    pub path: String,
    explicit: bool,
    pub acked: i64,
    pub tail: i64,
    pub through: Option<i64>,
}

impl Link {
    pub fn pending(&self) -> bool {
        self.tail > self.acked
    }
    pub fn describe(&self) -> Result<Json> {
        let acked = Offset::from_index(self.acked)?.to_string();
        let tail = Offset::from_index(self.tail)?.to_string();
        let kind = if self.explicit { "explicit" } else { "glob" };
        Ok(json!({
            "path": self.path,
            "link_type": kind,
            "acked_offset": acked,
            "tail_offset": tail,
            "has_pending": self.pending(),
        }))
    }
}

// Remember the last ** and expand it one complete segment at a time.
pub(super) fn matches(pattern: Option<&str>, path: &str) -> bool {
    let Some(pattern) = pattern else { return false };
    let mut parts = pattern.split('/').peekable();
    let mut segments = path.split('/').peekable();
    let mut star = None;
    while let Some(&segment) = segments.peek() {
        if parts.peek() == Some(&"**") {
            parts.next();
            star = Some((parts.clone(), segments.clone()));
            continue;
        }
        if parts.peek().is_some_and(|s| *s == "*" || *s == segment) {
            parts.next();
            segments.next();
            continue;
        }
        let Some((resume, skip)) = &mut star else {
            return false;
        };
        if skip.next().is_none() {
            return false;
        }
        parts = resume.clone();
        segments = skip.clone();
    }
    parts.all(|part| part == "**")
}

impl<D: Database + ?Sized> Hub<'_, D> {
    fn attach(
        &self,
        sub: &Subscription,
        path: &str,
        id: Option<i64>,
        explicit: bool,
        acked: i64,
    ) -> Result<()> {
        self.db.query(
            "INSERT INTO ds_link(subscription,path,log,explicit,acked) VALUES(?,?,?,?,?)
            ON CONFLICT(subscription,path) DO UPDATE SET
            explicit=max(ds_link.explicit,excluded.explicit), log=excluded.log,
            acked=CASE WHEN ds_link.log IS excluded.log THEN ds_link.acked ELSE excluded.acked END,
            through=CASE WHEN ds_link.log IS excluded.log THEN ds_link.through END",
            args![sub.id, path, id, explicit, acked],
        )?;
        Ok(())
    }

    pub(super) fn include(&self, sub: &Subscription, paths: &[&str]) -> Result<()> {
        for &path in paths {
            if sub.kind == Kind::Pull && path == sub.destination {
                return Err(Failure::bad("WAKE_CYCLE"));
            }
            let rows = self.db.query(
                "SELECT id,tail FROM ds_log WHERE path=? AND deleted=0
                AND (expires IS NULL OR expires>?)",
                args![self.absolute(path).as_str(), self.now],
            )?;
            let entry = one(rows)?;
            let id = entry.as_ref().map(|r| r.number(0)).transpose()?;
            let tail = entry
                .as_ref()
                .map(|r| r.number(1))
                .transpose()?
                .unwrap_or(0);
            self.attach(sub, path, id, true, tail)?;
        }
        Ok(())
    }

    pub(super) fn exclude(&self, sub: &Subscription, path: &str) -> Result<()> {
        let sql = if matches(sub.pattern.as_deref(), path) {
            "UPDATE ds_link SET explicit=0 WHERE subscription=? AND path=?"
        } else {
            "DELETE FROM ds_link WHERE subscription=? AND path=? AND explicit=1"
        };
        self.db.query(sql, args![sub.id, path])?;
        Ok(())
    }

    fn relevant(&self, sub: &Subscription, path: &str) -> Result<bool> {
        if sub.kind == Kind::Pull && path == sub.destination {
            return Ok(false);
        }
        if matches(sub.pattern.as_deref(), path) {
            return Ok(true);
        }
        Ok(!self
            .db
            .query(
                "SELECT 1 FROM ds_link WHERE subscription=? AND path=? AND explicit=1",
                args![sub.id, path],
            )?
            .is_empty())
    }

    pub(super) fn discover(&self, sub: &Subscription, backfill: bool) -> Result<()> {
        let mut mark = sub.watermark;
        loop {
            let logs = self.db.query(
                "SELECT id,path,tail,deleted,expires FROM ds_log WHERE id>? ORDER BY id LIMIT 256",
                args![mark],
            )?;
            for row in &logs {
                mark = row.number(0)?;
                self.consider(sub, row, backfill)?;
            }
            if logs.len() < 256 {
                break;
            }
        }
        if mark != sub.watermark {
            self.db.query(
                "UPDATE ds_subscription SET watermark=? WHERE id=?",
                args![mark, sub.id],
            )?;
        }
        Ok(())
    }

    fn consider(&self, sub: &Subscription, row: &super::super::Row, backfill: bool) -> Result<()> {
        if row.number(3)? != 0 || row.optional(4)?.is_some_and(|d| d <= self.now) {
            return Ok(());
        }
        let Some(path) = row.text(1)?.strip_prefix(self.mount.root) else {
            return Ok(());
        };
        if !self.relevant(sub, path)? {
            return Ok(());
        }
        let acked = if backfill { row.number(2)? } else { 0 };
        self.attach(sub, path, Some(row.number(0)?), false, acked)
    }

    pub(super) fn links(&self, sub: &Subscription) -> Result<Vec<Link>> {
        let rows=self.db.query("SELECT m.path,m.explicit,m.acked,m.through,coalesce(l.tail,0)
            FROM ds_link m LEFT JOIN ds_log l ON m.log=l.id AND l.deleted=0 AND (l.expires IS NULL OR l.expires>?)
            WHERE m.subscription=? ORDER BY m.path",args![self.now,sub.id])?;
        rows.into_iter()
            .map(|row| {
                Ok(Link {
                    path: row.text(0)?.into(),
                    explicit: row.number(1)? != 0,
                    acked: row.number(2)?,
                    through: row.optional(3)?,
                    tail: row.number(4)?,
                })
            })
            .collect()
    }

    pub(super) fn snapshot(&self, sub: &Subscription) -> Result<Vec<Json>> {
        let rows = self.links(sub)?;
        for link in &rows {
            self.db.query(
                "UPDATE ds_link SET through=? WHERE subscription=? AND path=?",
                args![link.tail, sub.id, link.path.as_str()],
            )?;
        }
        rows.iter().map(Link::describe).collect()
    }
}
