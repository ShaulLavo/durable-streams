use super::records::Records;
use crate::{Error, Offset, Position, Producer};

/// Metadata can borrow from a host or own text with the alloc feature.
#[cfg(feature = "alloc")]
pub type Text<'a> = alloc::borrow::Cow<'a, str>;
/// Borrowed metadata on allocator-free hosts.
#[cfg(not(feature = "alloc"))]
pub type Text<'a> = &'a str;

/// One encoding per stream, fixed at creation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Format {
    /// Appends are indivisible byte chunks. Catch-up concatenates them.
    Binary,
    /// JSON values with one level of array flattening on append.
    #[cfg(feature = "json")]
    Json,
}

impl Format {
    /// MIME type for a catch-up response.
    pub fn content_type(self) -> &'static str {
        match self {
            Self::Binary => "application/octet-stream",
            #[cfg(feature = "json")]
            Self::Json => "application/json",
        }
    }

    pub(crate) fn records(self, input: Append<'_>) -> Result<Records<'_>, Error> {
        if input.body.is_empty() && input.close {
            return Ok(Records::Empty);
        }
        if input.body.is_empty() {
            return Err(Error::EmptyBatch);
        }
        match self {
            Self::Binary => Ok(Records::One(input.body)),
            #[cfg(feature = "json")]
            Self::Json => super::json::records(input.body),
        }
    }
}

/// A request to append data, optionally closing in the same operation.
#[derive(Debug, Clone, Copy)]
pub struct Append<'a> {
    /// Empty only for close without data.
    pub body: &'a [u8],
    /// True to close after accepting this batch.
    pub close: bool,
    /// Optional retry identity for the entire batch.
    pub producer: Option<Producer<'a>>,
    /// Optional application ordering tag, independent of producer retries.
    pub seq: Option<&'a str>,
}

impl<'a> Append<'a> {
    /// Start an append. The payload is borrowed only for this call.
    pub fn data(body: &'a [u8]) -> Self {
        Self {
            body,
            close: false,
            producer: None,
            seq: None,
        }
    }

    /// Atomically close after writing this batch.
    #[must_use]
    pub fn close(mut self) -> Self {
        self.close = true;
        self
    }

    /// Require a lexicographically increasing Stream-Seq for this stream.
    #[must_use]
    pub fn ordered(mut self, seq: &'a str) -> Self {
        self.seq = Some(seq);
        self
    }

    /// Make retries with the same producer and sequence idempotent.
    #[must_use]
    pub fn by(mut self, producer: Producer<'a>) -> Self {
        self.producer = Some(producer);
        self
    }
}

/// Consistent metadata for a single stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Head<'a> {
    /// Immutable content format.
    pub format: Format,
    /// Oldest resumable position.
    pub earliest: Offset,
    /// Current position after the most recent record.
    pub tail: Offset,
    /// Once true, no further writes are accepted.
    pub closed: bool,
    /// ID of the producer that closed the stream, if supplied.
    pub closed_by: Option<Text<'a>>,
    /// Last accepted Stream-Seq. Ordered bytewise across the whole stream.
    pub last_seq: Option<Text<'a>>,
}

impl Head<'_> {
    /// A new empty stream.
    pub fn empty(format: Format) -> Self {
        Self {
            format,
            earliest: Offset::ZERO,
            tail: Offset::ZERO,
            closed: false,
            closed_by: None,
            last_seq: None,
        }
    }

    /// Resolve a read position once. Reuse this result across long-poll waits.
    pub fn resolve(&self, from: Position) -> Result<Offset, Error> {
        self.validate()?;
        let offset = match from {
            Position::Start => Offset::ZERO,
            Position::Now => self.tail,
            Position::After(value) => value,
        };
        if offset < self.earliest {
            return Err(Error::Expired {
                earliest: self.earliest,
            });
        }
        if offset > self.tail {
            return Err(Error::InvalidOffset);
        }
        Ok(offset)
    }
}

/// Write result inside the host transaction. Publish only after the outer commit.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct Receipt {
    /// Current stream head, including for duplicate acknowledgements.
    pub tail: Offset,
    /// No data was added because the request was already applied.
    pub duplicate: bool,
    /// Whether the stream is now closed.
    pub closed: bool,
}

/// Validated change passed to a storage implementation.
#[derive(Debug)]
#[non_exhaustive]
pub struct Batch<'a> {
    /// Previous tail. The first new record has ordinal previous + 1.
    pub previous: Offset,
    /// Each element occupies one record position.
    pub(crate) records: Records<'a>,
    /// New tail after the change.
    pub tail: Offset,
    /// Updated producer state to store atomically with the records.
    pub producer: Option<Producer<'a>>,
    /// Optional application ordering tag, independent of producer retries.
    pub seq: Option<&'a str>,
    /// Transition to the closed state.
    pub close: bool,
}
