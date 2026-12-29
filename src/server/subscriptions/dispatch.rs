use super::{
    Columns, Database, Hub, Kind, Result, Session, Subscription, invalid, json, links::Link,
};
use crate::{Append, Error};
use alloc::{
    format,
    string::{String, ToString},
    vec::Vec,
};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};

const ESCAPE: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'_')
    .remove(b'~')
    .remove(b'.');

/// Delivery work to perform after the enclosing transaction commits.
pub enum Wake {
    /// Wake event appended to the given stream. Notify its readers.
    Pull(String),
    /// Sign and deliver this snapshot outside the transaction.
    Webhook(Delivery),
}

/// Webhook payload for one lease. The body includes a private callback token.
/// Do not log or persist the serialized request in plaintext.
pub struct Delivery {
    /// Webhook endpoint authorized by the host.
    pub url: String,
    /// Serialize and sign exactly these bytes.
    pub body: String,
    /// Lease duration in milliseconds.
    pub timeout: i64,
}

impl<D: Database + ?Sized> Hub<'_, D> {
    /// Find subscriptions needing discovery, retry, lease expiry or a new wake.
    pub fn due(&self) -> Result<Vec<String>> {
        let rows = self.db.query(
            "SELECT s.name FROM ds_subscription s WHERE s.root=?1 AND s.removed=0 AND (
            s.watermark < (SELECT max(id) FROM ds_log) OR s.until<=?2 OR
            (s.wake IS NULL AND s.retry<=?2 AND EXISTS(
                SELECT 1 FROM ds_link m JOIN ds_log l ON l.id=m.log WHERE m.subscription=s.id
                AND l.deleted=0 AND (l.expires IS NULL OR l.expires>?2) AND m.acked<l.tail
            ))) ORDER BY s.id",
            args![self.mount.root, self.now],
        )?;
        rows.iter().map(|row| Ok(row.text(0)?.into())).collect()
    }

    fn refresh(&self, name: &str) -> Result<Subscription> {
        self.db.query(
            "UPDATE ds_subscription SET wake=NULL,holder=NULL,until=NULL,digest=NULL
            WHERE root=? AND name=? AND until<=?",
            args![self.mount.root, name, self.now],
        )?;
        let sub = self.get(name)?;
        self.discover(&sub, false)?;
        Ok(sub)
    }

    /// Reserve at most one wake inside a write transaction. The host supplies
    /// a unique public wake ID and a separate random secret for webhook callbacks.
    pub fn prepare(&self, name: &str, wake: &str, token: &str) -> Result<Option<Wake>> {
        if wake.is_empty() {
            return Err(invalid());
        }
        let sub = self.refresh(name)?;
        if sub.wake.is_some() || sub.retry > self.now {
            return Ok(None);
        }
        let Some(pending) = self.links(&sub)?.into_iter().find(Link::pending) else {
            return Ok(None);
        };
        let generation = sub.generation.checked_add(1).ok_or(Error::Overflow)?;
        self.db.query(
            "UPDATE ds_subscription SET wake=?,generation=? WHERE id=?",
            args![wake, generation, sub.id],
        )?;
        if sub.kind == Kind::Pull {
            let body = json!({
                "type": "wake",
                "subscription_id": name,
                "stream": pending.path,
                "generation": generation,
                "ts": self.now,
            })
            .to_string();
            let path = self.absolute(&sub.destination);
            let mut write = super::super::Write::from(Append::data(body.as_bytes()));
            write.content_type = Some("application/json");
            Session::new(self.db, self.now).append(&path, write)?;
            return Ok(Some(Wake::Pull(path)));
        }
        self.mount.approve(&sub.destination)?;
        let streams = self.acquire(&sub, "webhook", token)?;
        let callback = format!(
            "{}__ds/subscriptions/{}/callback",
            self.mount.base_url,
            utf8_percent_encode(name, ESCAPE)
        );
        let body = json!({
            "subscription_id": name,
            "wake_id": wake,
            "generation": generation,
            "streams": streams,
            "callback_token": token,
            "callback_url": callback,
        })
        .to_string();
        Ok(Some(Wake::Webhook(Delivery {
            url: sub.destination,
            body,
            timeout: sub.lease,
        })))
    }

    /// A synchronous completion advances each cursor only through its issued
    /// snapshot. A late completion after lease expiry or deletion is ignored.
    pub fn completed(&self, name: &str, wake: &str) -> Result<()> {
        let Some(sub) = self.find(name)? else {
            return Ok(());
        };
        if sub.kind != Kind::Webhook
            || sub.wake.as_deref() != Some(wake)
            || sub.until.is_none_or(|t| t <= self.now)
        {
            return Ok(());
        }
        self.db.query(
            "UPDATE ds_link SET acked=max(acked,through)
             WHERE subscription=? AND through IS NOT NULL",
            args![sub.id],
        )?;
        self.release(&sub)
    }

    /// Save the retry time. Jitter is a host-supplied integer in 0..=400.
    pub fn failed(&self, name: &str, wake: &str, jitter: u16) -> Result<()> {
        if jitter > 400 {
            return Err(invalid());
        }
        self.db.query(
            "UPDATE ds_subscription SET wake=NULL,holder=NULL,digest=NULL,until=NULL,
             retry=?1+min(60000,1000 << min(attempts,6))*?2/1000, attempts=attempts+1
             WHERE root=?3 AND name=?4 AND wake=?5 AND removed=0 AND kind='webhook'",
            args![
                self.now,
                800 + i64::from(jitter),
                self.mount.root,
                name,
                wake
            ],
        )?;
        Ok(())
    }
}
