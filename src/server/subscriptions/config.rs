use super::{
    Database, Failure, Hub, Json, Kind, Mount, Result, Subscription, digest, invalid, json,
    links::matches, string,
};
use alloc::{string::ToString, vec::Vec};

pub(super) fn relative(path: &str) -> Result<&str> {
    if path.contains(['?', '#', '\0', '\\']) || path.split('/').next() == Some("__ds") {
        return Err(invalid());
    }
    if path.split('/').any(|s| matches!(s, "" | "." | "..")) {
        return Err(invalid());
    }
    Ok(path)
}

pub(super) fn paths(value: &Json) -> Result<Vec<&str>> {
    let rows = value.as_array().ok_or_else(invalid)?;
    let mut names = rows
        .iter()
        .map(|item| relative(string(item)?))
        .collect::<Result<Vec<_>>>()?;
    names.sort_unstable();
    names.dedup();
    Ok(names)
}

fn loopback(url: &str) -> bool {
    let Some(tail) = url.strip_prefix("http://") else {
        return false;
    };
    let Some(host) = tail.split('/').next() else {
        return false;
    };
    let (name, port) = host.split_once(':').unwrap_or((host, "80"));
    matches!(name, "localhost" | "127.0.0.1") && port.parse::<u16>().is_ok_and(|p| p > 0)
}

impl Mount<'_> {
    pub(super) fn approve(&self, url: &str) -> Result<()> {
        let trusted = url.starts_with("https://") && self.destinations.iter().any(|d| d == url);
        let development = self.allow_local && loopback(url);
        if self.key_id.is_none() || !(trusted || development) {
            return Err(Failure::bad("WEBHOOK_URL_REJECTED"));
        }
        Ok(())
    }
}

struct Config<'a> {
    kind: Kind,
    pattern: Option<&'a str>,
    destination: &'a str,
    lease: i64,
    description: Option<&'a str>,
    streams: Vec<&'a str>,
}

impl<'a> Config<'a> {
    fn parse(data: &'a Json) -> Result<Self> {
        let kind = Kind::parse(string(&data["type"])?)?;
        let pattern = data
            .get("pattern")
            .map(string)
            .transpose()?
            .map(relative)
            .transpose()?;
        let streams = data
            .get("streams")
            .map(paths)
            .transpose()?
            .unwrap_or_default();
        if pattern.is_none() && streams.is_empty() {
            return Err(invalid());
        }
        let destination = match kind {
            Kind::Webhook => string(&data["webhook"]["url"])?,
            Kind::Pull => relative(string(&data["wake_stream"])?)?,
        };
        let lease = data
            .get("lease_ttl_ms")
            .map_or(Some(30_000), Json::as_i64)
            .filter(|x| (1..=i64::from(i32::MAX)).contains(x))
            .ok_or_else(invalid)?;
        let description = data
            .get("description")
            .filter(|s| !s.is_null())
            .map(|s| s.as_str().ok_or_else(invalid))
            .transpose()?;
        Ok(Self {
            kind,
            pattern,
            destination,
            lease,
            description,
            streams,
        })
    }

    fn fingerprint(&self) -> alloc::string::String {
        digest(
            &json!([
                self.kind.text(),
                self.pattern,
                self.streams,
                self.destination,
                self.lease,
                self.description
            ])
            .to_string(),
        )
    }
}

impl<D: Database + ?Sized> Hub<'_, D> {
    fn check(&self, cfg: &Config<'_>) -> Result<()> {
        if cfg.kind == Kind::Webhook {
            return self.mount.approve(cfg.destination);
        }
        if matches(cfg.pattern, cfg.destination) || cfg.streams.contains(&cfg.destination) {
            return Err(Failure::bad("WAKE_CYCLE"));
        }
        let path = self.absolute(cfg.destination);
        let rows = self.db.query(
            "SELECT 1 FROM ds_log WHERE path=? AND mime='application/json'
             AND deleted=0 AND closed=0 AND (expires IS NULL OR expires>?)",
            args![path.as_str(), self.now],
        )?;
        if rows.is_empty() {
            return Err(Failure::bad("INVALID_WAKE_STREAM"));
        }
        Ok(())
    }

    pub(super) fn register(&self, name: &str, data: &Json) -> Result<(u16, Subscription)> {
        let cfg = Config::parse(data)?;
        let hash = cfg.fingerprint();
        if let Some(current) = self.find(name)? {
            if current.removed || current.config != hash {
                return Err(Failure::conflict("SUBSCRIPTION_CONFLICT"));
            }
            return Ok((200, current));
        }
        self.check(&cfg)?;
        let insert = "INSERT INTO ds_subscription(
            root, name, config, kind, pattern, destination, lease, description, created
        ) VALUES(?,?,?,?,?,?,?,?,?)";
        self.db.query(
            insert,
            args![
                self.mount.root,
                name,
                hash.as_str(),
                cfg.kind.text(),
                cfg.pattern,
                cfg.destination,
                cfg.lease,
                cfg.description,
                self.now,
            ],
        )?;
        let sub = self.get(name)?;
        self.discover(&sub, true)?;
        self.include(&sub, &cfg.streams)?;
        Ok((201, sub))
    }
}
