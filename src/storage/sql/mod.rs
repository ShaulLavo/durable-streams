//! Shared SQL for the transaction adapter and the server.
pub(crate) const SCHEMA: &str = include_str!("schema.sql");
pub(crate) const INHERITED: &str =
    concat!(include_str!("chain.sql"), include_str!("inherited.sql"));

#[cfg(feature = "server")]
pub(crate) const INHERITED_LENGTHS: &str = concat!(
    include_str!("chain.sql"),
    "SELECT group_concat(n) FROM (
       SELECT length(r.body) AS n FROM chain c JOIN ds_record r ON r.stream=c.id
       WHERE r.position>max(?2,c.lo) AND r.position<=min(?3,c.hi) ORDER BY r.position)"
);
