//! HTTP requests, responses and live delivery.
mod sse;
pub(super) mod wire;
pub use wire::Headers;

use super::{Database, Failure, Page, Read, Result, Session};
use crate::{Offset, Position};
use alloc::{format, string::ToString, vec::Vec};

/// Already decoded HTTP request. Preserve duplicate query entries.
#[derive(Default, Debug)]
pub struct Request<'a> {
    /// HTTP method in upper case.
    pub method: &'a str,
    /// Full URL path used as the stream key.
    pub path: &'a str,
    /// Request URL for the creation Location field.
    pub url: &'a str,
    /// HTTP headers. Names are case insensitive.
    pub headers: &'a [(&'a str, &'a str)],
    /// Decoded URL parameters.
    pub query: &'a [(&'a str, &'a str)],
    /// Entity body bytes after transport decoding.
    pub body: &'a [u8],
}

/// HTTP delivery mode.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub enum Mode {
    /// Return one bounded page.
    #[default]
    CatchUp,
    /// Wait for data or a timeout at the tail.
    LongPoll,
    /// Emit one SSE frame pair per page.
    Events,
}

/// The only state a host holds while waiting for a wakeup.
#[derive(Clone, Copy, Debug)]
pub struct Follow {
    /// Original stream identity. Re-creation terminates the read.
    pub id: i64,
    /// Concrete offset, even for requests starting at now.
    pub after: Offset,
    /// Last live-mode cursor.
    pub cursor: u64,
    /// Transport mode to resume.
    pub mode: Mode,
}

/// Either send a response or wait outside the transaction.
#[derive(Debug)]
pub enum Step {
    /// Deliver the response. SSE responses can carry another checkpoint.
    Send(Response),
    /// Wait for a notification or timeout, then call [Session::resume].
    Wait(Follow),
}

/// One complete response or one SSE chunk.
#[derive(Debug)]
pub struct Response {
    /// HTTP status.
    pub status: u16,
    /// Headers for the first response.
    pub headers: Headers,
    /// Already framed entity bytes.
    pub body: Vec<u8>,
    /// For SSE only. Absence ends the response.
    pub follow: Option<Follow>,
    /// Notify local readers after the outer commit.
    pub changed: bool,
}

impl Response {
    pub(super) fn new(status: u16) -> Self {
        Self {
            status,
            headers: wire::headers(),
            body: Vec::new(),
            follow: None,
            changed: false,
        }
    }

    pub(super) fn set(&mut self, key: &'static str, value: impl ToString) {
        let value = value.to_string();
        if let Some((_, prior)) = self.headers.iter_mut().find(|(name, _)| *name == key) {
            *prior = value;
            return;
        }
        self.headers.push((key, value));
    }

    pub(super) fn position(&mut self, tail: Offset, closed: bool) {
        self.set("Stream-Next-Offset", tail);
        if closed {
            self.set("Stream-Closed", "true");
        }
    }
}

impl Failure {
    /// Translate a rejection after rollback. Storage errors stay private to the host.
    pub fn into_response(self) -> core::result::Result<Response, crate::Error> {
        match self {
            Self::Store(error) => Err(error),
            Self::Rejected {
                status,
                message,
                headers,
            } => {
                let mut result = Response::new(status);
                result.headers.extend(headers);
                result.set("Content-Type", "text/plain");
                result.body = message.as_bytes().to_vec();
                Ok(result)
            }
        }
    }
}

const METHODS: &str = "GET, HEAD, PUT, POST, DELETE, OPTIONS";
const ALLOWED: &str = concat!(
    "Content-Type, If-None-Match, Stream-Seq, Stream-TTL, Stream-Expires-At, Stream-Closed, ",
    "Stream-Forked-From, Stream-Fork-Offset, Stream-Fork-Sub-Offset, ",
    "Producer-Id, Producer-Epoch, Producer-Seq"
);

fn options(method: &str) -> Response {
    if method != "OPTIONS" {
        let mut output = Response::new(405);
        output.set("Allow", METHODS);
        return output;
    }
    let mut output = Response::new(204);
    output.set("Access-Control-Allow-Methods", METHODS);
    output.set("Access-Control-Allow-Headers", ALLOWED);
    output
}

impl<D: Database + ?Sized> Session<'_, D> {
    /// Handle one request in a host transaction. Roll back on error. Commit before
    /// sending any bytes or waiting for another page.
    pub fn handle(&self, r: &Request<'_>) -> Result<Step> {
        let response = match r.method {
            "PUT" => self.put(r)?,
            "POST" => self.post(r)?,
            "HEAD" => self.head(r.path)?,
            "GET" => return self.get(r),
            "DELETE" => self.drop_stream(r.path)?,
            _ => options(r.method),
        };
        Ok(Step::Send(response))
    }

    fn put(&self, r: &Request<'_>) -> Result<Response> {
        let result = self.create(r.path, r.create()?)?;
        let mut output = Response::new(if result.created { 201 } else { 200 });
        output.set("Content-Type", result.mime);
        output.position(result.tail, result.closed);
        if result.created {
            output.set("Location", r.url);
        }
        output.changed = result.created;
        Ok(output)
    }

    fn post(&self, r: &Request<'_>) -> Result<Response> {
        let write = r.write()?;
        let result = self.append(r.path, write)?;
        let receipt = result.receipt;
        let accepted = write.input.producer.is_some() && !receipt.duplicate && !r.body.is_empty();
        let mut output = Response::new(if accepted { 200 } else { 204 });
        output.position(receipt.tail, receipt.closed);
        output.changed = !receipt.duplicate;
        if let (Some(producer), Some(seq)) = (write.input.producer, result.producer_seq) {
            output.set("Producer-Epoch", producer.sequence().epoch);
            output.set("Producer-Seq", seq);
        }
        Ok(output)
    }

    fn head(&self, path: &str) -> Result<Response> {
        let meta = self.metadata(path)?;
        let mut output = Response::new(200);
        output.set("Content-Type", meta.mime);
        output.position(meta.head.tail, meta.head.closed);
        match (meta.ttl, meta.expires) {
            (Some(ttl), _) => output.set("Stream-TTL", ttl),
            (_, Some(at)) => output.set("Stream-Expires-At", wire::rfc3339(at)?),
            _ => {}
        }
        Ok(output)
    }

    fn drop_stream(&self, path: &str) -> Result<Response> {
        self.delete(path)?;
        let mut response = Response::new(204);
        response.changed = true;
        Ok(response)
    }

    fn get(&self, r: &Request<'_>) -> Result<Step> {
        let (from, mode, prior) = r.read_parameters()?;
        let page = self.read(
            r.path,
            Read {
                from,
                expected_id: None,
            },
        )?;
        let follow = Follow {
            id: page.id,
            after: page.data.next_offset(),
            mode,
            cursor: self.cursor(prior),
        };
        if mode == Mode::Events {
            return event_response(page, follow);
        }
        if mode == Mode::LongPoll && page.data.should_wait() {
            return Ok(Step::Wait(follow));
        }
        let cache = (from != Position::Now).then(|| r.header("if-none-match").unwrap_or_default());
        Ok(entity(page, follow, cache))
    }

    fn cursor(&self, prior: Option<u64>) -> u64 {
        let current = u64::try_from(self.now / 1000).unwrap_or_default();
        current.max(prior.map_or(0, |n| n.saturating_add(1)))
    }

    /// Re-read durable state in a fresh transaction. Set `timeout` only at the
    /// delivery timeout, never on an ordinary periodic storage recheck.
    pub fn resume(&self, path: &str, pending: Follow, timeout: bool) -> Result<Step> {
        let page = self.read(
            path,
            Read {
                from: Position::After(pending.after),
                expected_id: Some(pending.id),
            },
        )?;
        if !timeout && page.data.should_wait() {
            return Ok(Step::Wait(pending));
        }
        let follow = Follow {
            after: page.data.next_offset(),
            cursor: self.cursor(Some(pending.cursor)),
            ..pending
        };
        if pending.mode == Mode::Events {
            return event_response(page, follow);
        }
        Ok(entity(page, follow, None))
    }
}

fn event_response(page: Page, next: Follow) -> Result<Step> {
    let mut out = Response::new(200);
    out.set("Content-Type", "text/event-stream");
    out.set("Cache-Control", "no-cache, no-transform");
    out.set("X-Accel-Buffering", "no");
    if sse::binary(&page.mime) {
        out.set("Stream-SSE-Data-Encoding", "base64");
    }
    out.body = sse::events(&page, next.cursor)?;
    out.follow = (!page.data.closed()).then_some(next);
    Ok(Step::Send(out))
}

fn matches_tag(output: &mut Response, page: &Page, requested: &str) -> bool {
    let tag = format!(
        "\"{}-{}-{}-{}-{}\"",
        page.id,
        page.after,
        page.data.next_offset(),
        u8::from(page.data.up_to_date()),
        u8::from(page.data.closed())
    );
    output.set("ETag", &tag);
    output.set("Cache-Control", "private, no-cache");
    requested
        .split(',')
        .map(str::trim)
        .any(|s| s == "*" || s.strip_prefix("W/").unwrap_or(s) == tag)
}

fn entity(page: Page, follow: Follow, cache: Option<&str>) -> Step {
    let mut output = Response::new(200);
    output.position(page.data.next_offset(), page.data.closed());
    if page.data.up_to_date() {
        output.set("Stream-Up-To-Date", "true");
    }
    let live = follow.mode == Mode::LongPoll;
    if live {
        output.set("Stream-Cursor", follow.cursor);
    }
    output.set("Content-Type", &page.mime);
    if live && page.data.records().is_empty() {
        output.status = 204;
        return Step::Send(output);
    }
    if cache.is_some_and(|requested| matches_tag(&mut output, &page, requested)) {
        output.status = 304;
        return Step::Send(output);
    }
    output.body = page.data.body();
    Step::Send(output)
}
