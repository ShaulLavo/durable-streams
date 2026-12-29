//! Ordered event streams for hosts that own persistence, I/O and scheduling.
//!
//! With `alloc`, `Stream` uses a synchronous `Store`.
//! Without default features, [Head] provides the same heap-free read
//! and append decisions for hosts that perform I/O themselves.
//!
//! ```
//! # #[cfg(feature="alloc")] {
//! use durable_streams::{Append, Format, Position, Stream};
//!
//! let mut stream = Stream::memory(Format::Binary);
//! let saved = stream.append(Append::data(b"one"))?;
//! stream.append(Append::data(b"two").close())?;
//! let page = stream.read(Position::After(saved.tail), 64)?;
//! assert_eq!(page.body(), b"two");
//! assert!(page.closed());
//! # }
//! # Ok::<(), durable_streams::Error>(())
//! ```

#![no_std]
#![forbid(unsafe_code)]

#[cfg(feature = "alloc")]
extern crate alloc;

mod error;
#[cfg(feature = "json")]
mod json;
#[cfg(feature = "alloc")]
mod memory;
mod offset;
mod plan;
mod producer;
mod records;
#[cfg(any(feature = "server", feature = "sqlite"))]
mod sqlite_range {
    pub(crate) const INHERITED: &str =
        concat!(include_str!("chain.sql"), include_str!("inherited.sql"));
}
#[cfg(feature = "server")]
pub mod server;
#[cfg(feature = "sqlite")]
pub mod sqlite;
#[cfg(feature = "alloc")]
mod store;
mod stream;

pub use error::Error;
#[cfg(feature = "alloc")]
pub use memory::Memory;
pub use offset::{Offset, Position};
pub use plan::{AppendPlan, ReadPlan};
pub use producer::{Producer, Sequence};
#[cfg(feature = "alloc")]
pub use store::{Page, Store, Stream};
pub use stream::{Append, Batch, Format, Head, Receipt, Text};
