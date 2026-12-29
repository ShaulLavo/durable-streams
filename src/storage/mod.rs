//! Storage adapters and the synchronous stream facade.
mod memory;
#[cfg(any(feature = "server", feature = "sqlite"))]
pub(crate) mod sql;
#[cfg(feature = "sqlite")]
pub mod sqlite;
mod store;

pub use memory::Memory;
pub use store::{Page, Store, Stream};
