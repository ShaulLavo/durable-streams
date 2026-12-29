#[derive(Debug)]
pub(crate) enum Records<'a> {
    Empty,
    One(&'a [u8]),
    #[cfg(feature = "json")]
    Batch(alloc::vec::Vec<&'a [u8]>),
}

impl<'a> Records<'a> {
    pub(crate) fn as_slice(&self) -> &[&'a [u8]] {
        match self {
            Self::Empty => &[],
            Self::One(row) => core::slice::from_ref(row),
            #[cfg(feature = "json")]
            Self::Batch(rows) => rows,
        }
    }
}
