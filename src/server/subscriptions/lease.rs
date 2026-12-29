use super::{
    Database, Failure, Hub, Json, Result, Subscription, digest, fenced, invalid, json, links::Link,
    string,
};
use crate::Offset;
use alloc::vec::Vec;
use subtle::ConstantTimeEq;

impl<D: Database + ?Sized> Hub<'_, D> {
    pub(super) fn acquire(
        &self,
        sub: &Subscription,
        worker: &str,
        token: &str,
    ) -> Result<Vec<Json>> {
        if token.len() < 32 {
            return Err(Failure::bad("MISSING_ENTROPY"));
        }
        let deadline = self.now.checked_add(sub.lease).ok_or_else(invalid)?;
        self.db.query(
            "UPDATE ds_subscription SET holder=?,digest=?,until=? WHERE id=?",
            args![worker, digest(token).as_str(), deadline, sub.id],
        )?;
        self.snapshot(sub)
    }

    fn authorize(&self, sub: &Subscription, input: &Json, auth: Option<&str>) -> Result<()> {
        if sub.wake.is_none() || sub.wake.as_deref() != input["wake_id"].as_str() {
            return Err(fenced());
        }
        if input["generation"].as_i64() != Some(sub.generation) {
            return Err(fenced());
        }
        if sub.until.is_none_or(|until| until <= self.now) {
            return Err(fenced());
        }
        let expected = sub.digest.as_ref().ok_or_else(fenced)?;
        let unauthorized = || Failure::reject(401, "UNAUTHORIZED");
        let token = auth
            .and_then(|s| s.strip_prefix("Bearer "))
            .ok_or_else(unauthorized)?;
        if !bool::from(expected.as_bytes().ct_eq(digest(token).as_bytes())) {
            return Err(unauthorized());
        }
        Ok(())
    }

    fn acknowledge(&self, sub: &Subscription, links: &mut [Link], ack: &Json) -> Result<()> {
        let path = string(&ack["stream"])?;
        let i = links
            .binary_search_by(|link| link.path.as_str().cmp(path))
            .map_err(|_| fenced())?;
        let link = &mut links[i];
        let through = link.through.ok_or_else(fenced)?;
        let bad = || Failure::bad("INVALID_OFFSET");
        let position = string(&ack["offset"])?
            .parse::<Offset>()
            .map_err(|_| bad())?
            .index();
        if !(link.acked..=through).contains(&position) {
            return Err(bad());
        }
        self.db.query(
            "UPDATE ds_link SET acked=? WHERE subscription=? AND path=?",
            args![position, sub.id, path],
        )?;
        link.acked = position;
        Ok(())
    }

    pub(super) fn release(&self, sub: &Subscription) -> Result<()> {
        self.db.query(
            "UPDATE ds_subscription SET wake=NULL, digest=NULL, holder=NULL, until=NULL,
             attempts=0, retry=0 WHERE id=?",
            args![sub.id],
        )?;
        Ok(())
    }

    pub(super) fn confirm(
        &self,
        sub: &Subscription,
        input: &Json,
        auth: Option<&str>,
        release: bool,
    ) -> Result<Option<Json>> {
        self.authorize(sub, input, auth)?;
        if release {
            self.release(sub)?;
            return Ok(None);
        }
        let done = input
            .get("done")
            .map_or(Some(false), Json::as_bool)
            .ok_or_else(invalid)?;
        let mut links = self.links(sub)?;
        if let Some(acks) = input.get("acks") {
            for ack in acks.as_array().ok_or_else(invalid)? {
                self.acknowledge(sub, &mut links, ack)?;
            }
        }
        if !done {
            let until = self.now.checked_add(sub.lease).ok_or_else(invalid)?;
            self.db.query(
                "UPDATE ds_subscription SET until=? WHERE id=?",
                args![until, sub.id],
            )?;
        } else {
            self.release(sub)?;
        }
        Ok(Some(
            json!({"ok":true,"next_wake":done && links.iter().any(Link::pending)}),
        ))
    }
}
