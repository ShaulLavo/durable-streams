//! Deterministic stream decisions and record encodings.
#[cfg(feature = "json")]
mod json;
mod offset;
mod plan;
mod producer;
mod records;
mod stream;

#[cfg(feature = "json")]
pub(crate) use json::array;
pub use offset::{Offset, Position};
pub use plan::{AppendPlan, ReadPlan};
pub use producer::{Producer, Sequence};
pub use stream::{Append, Batch, Format, Head, Receipt, Text};
