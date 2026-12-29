use crate::Offset;
#[cfg(feature = "alloc")]
use alloc::boxed::Box;
use core::{error, fmt};

/// Rejected operation or failure in the backing store.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// A stream name is empty.
    InvalidName,
    /// No such stream.
    Missing,
    /// A stream already exists under this name with a different format.
    FormatMismatch,
    /// A time-limited stream needs the host to supply a transaction timestamp.
    ClockRequired,
    /// A fork still references records that would be removed.
    Referenced,
    /// Invalid or future offset.
    InvalidOffset,
    /// Earlier events were removed. Obtain a consistent snapshot and offset.
    Expired {
        /// Earliest available boundary.
        earliest: Offset,
    },
    /// A read must allow at least one record.
    InvalidLimit,
    /// An append must write at least one record or explicitly close.
    EmptyBatch,
    /// The end of the stream has already been committed.
    Closed {
        /// Final stream position.
        tail: Offset,
    },
    /// Empty producer ID, out-of-range numbers or invalid epoch transition.
    InvalidProducer,
    /// A new batch did not increase Stream-Seq.
    SequenceConflict,
    /// An old producer tried to write.
    Fenced {
        /// Current producer epoch.
        current: u64,
    },
    /// Producer skipped an append.
    Gap {
        /// Next sequence number required.
        expected: u64,
        /// The attempted sequence number.
        received: u64,
    },
    /// End of the representable offset range.
    Overflow,
    /// The backing store did not return a consistent range of records.
    Inconsistent,
    /// Storage adapter failure.
    #[cfg(feature = "alloc")]
    Storage(Box<dyn error::Error + Send + Sync>),
    /// The input was not a valid JSON document.
    #[cfg(feature = "json")]
    Json(serde_json::Error),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidName => write!(f, "empty stream name"),
            Self::Missing => write!(f, "stream does not exist"),
            Self::FormatMismatch => write!(f, "stream format mismatch"),
            Self::ClockRequired => write!(f, "supply a timestamp with sqlite::open_at"),
            Self::Referenced => write!(f, "a fork retains the requested prefix"),
            Self::InvalidOffset => write!(f, "invalid or future offset"),
            Self::Expired { earliest } => {
                write!(f, "offset expired, earliest available is {earliest}")
            }
            Self::InvalidLimit => write!(f, "read limit must be positive"),
            Self::EmptyBatch => write!(f, "empty append"),
            Self::Closed { tail } => write!(f, "stream closed at {tail}"),
            Self::SequenceConflict => write!(f, "stream sequence must increase"),
            Self::InvalidProducer => write!(f, "invalid producer id, epoch or sequence"),
            Self::Fenced { current } => write!(f, "stale producer epoch, current is {current}"),
            Self::Gap { expected, received } => {
                write!(f, "expected sequence {expected}, received {received}")
            }
            Self::Overflow => write!(f, "offset exhausted"),
            Self::Inconsistent => write!(f, "inconsistent stored stream"),
            #[cfg(feature = "alloc")]
            Self::Storage(e) => write!(f, "storage error: {e}"),
            #[cfg(feature = "json")]
            Self::Json(e) => write!(f, "invalid JSON: {e}"),
        }
    }
}

impl error::Error for Error {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        match self {
            #[cfg(feature = "alloc")]
            Self::Storage(error) => Some(error.as_ref()),
            #[cfg(feature = "json")]
            Self::Json(error) => Some(error),
            _ => None,
        }
    }
}
