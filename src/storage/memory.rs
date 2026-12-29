use crate::{Batch, Error, Format, Head, Offset, Sequence, Store};
use alloc::{
    collections::{BTreeMap, VecDeque},
    string::String,
    vec::Vec,
};

/// In-process reference backend. Dropping it discards all data.
pub struct Memory {
    head: Head<'static>,
    rows: VecDeque<Vec<u8>>,
    producers: BTreeMap<String, Sequence>,
}

impl Memory {
    /// Create an empty store.
    pub fn new(format: Format) -> Self {
        Self {
            head: Head::empty(format),
            rows: VecDeque::new(),
            producers: BTreeMap::new(),
        }
    }

    fn index(&self, pos: Offset) -> Result<usize, Error> {
        usize::try_from(pos.index() - self.head.earliest.index()).map_err(|_| Error::Inconsistent)
    }
}

impl Store for Memory {
    fn head(&self) -> Result<Head<'static>, Error> {
        Ok(self.head.clone())
    }

    fn producer(&self, id: &str) -> Result<Option<Sequence>, Error> {
        Ok(self.producers.get(id).copied())
    }

    fn commit(&mut self, batch: Batch<'_>) -> Result<(), Error> {
        if self.head.closed || self.head.tail != batch.previous {
            return Err(Error::Inconsistent);
        }
        self.rows
            .extend(batch.records().iter().map(|row| row.to_vec()));
        self.head.tail = batch.tail;
        self.head.closed = batch.close;
        self.head.closed_by = batch
            .producer
            .filter(|_| batch.close)
            .map(|p| String::from(p.id).into());
        if let Some(seq) = batch.seq {
            self.head.last_seq = Some(String::from(seq).into());
        }
        if let Some(p) = batch.producer {
            self.producers.insert(p.id.into(), p.sequence);
        }
        Ok(())
    }

    fn range(&self, after: Offset, count: usize) -> Result<Vec<Vec<u8>>, Error> {
        let start = self.index(after)?;
        Ok(self.rows.iter().skip(start).take(count).cloned().collect())
    }

    fn trim(&mut self, through: Offset) -> Result<(), Error> {
        let end = self.index(through)?;
        if end > self.rows.len() {
            return Err(Error::Inconsistent);
        }
        self.rows.drain(..end);
        self.head.earliest = through;
        Ok(())
    }
}
