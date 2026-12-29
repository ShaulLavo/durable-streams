use crate::Error;
use core::{fmt, str::FromStr};

/// A position between records in one stream. The fixed-width wire form sorts
/// lexicographically. Never compare positions across stream identities.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Offset(i64);

impl Offset {
    /// Before the first record.
    pub const ZERO: Self = Self(0);

    /// Reconstruct a storage position. Reject negative values.
    pub fn from_index(index: i64) -> Result<Self, Error> {
        if index < 0 {
            return Err(Error::InvalidOffset);
        }
        Ok(Self(index))
    }

    /// Internal ordinal for storage adapters. Use Display on the wire.
    pub fn index(self) -> i64 {
        self.0
    }

    pub(crate) fn advance(self, count: usize) -> Result<Self, Error> {
        let delta = i64::try_from(count).map_err(|_| Error::Overflow)?;
        self.0.checked_add(delta).map(Self).ok_or(Error::Overflow)
    }
}

impl fmt::Display for Offset {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:016x}", self.0)
    }
}

impl FromStr for Offset {
    type Err = Error;
    fn from_str(value: &str) -> Result<Self, Error> {
        if value.len() != 16 || !value.bytes().all(is_lower_hex) {
            return Err(Error::InvalidOffset);
        }
        let index = i64::from_str_radix(value, 16).map_err(|_| Error::InvalidOffset)?;
        Self::from_index(index)
    }
}

fn is_lower_hex(byte: u8) -> bool {
    byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)
}

/// Where the next read starts. Use the returned page offset for subsequent reads.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Position {
    /// The original beginning, which may have expired.
    #[default]
    Start,
    /// Resolve the tail once, then use the concrete offset.
    Now,
    /// Resume after the named record.
    After(Offset),
}

impl FromStr for Position {
    type Err = Error;
    fn from_str(value: &str) -> Result<Self, Error> {
        match value {
            "-1" => Ok(Self::Start),
            "now" => Ok(Self::Now),
            token => Ok(Self::After(token.parse()?)),
        }
    }
}
