use crate::{
    Append, AppendPlan, Batch, Error, Format, Head, Memory, Offset, Position, Receipt, Sequence,
};
use alloc::vec::Vec;

/// Storage for a single stream. The host must serialize writers, including
/// producer validation, and present a consistent snapshot throughout a read.
/// All changes in a batch must succeed or fail together.
pub trait Store {
    /// Read current metadata.
    fn head(&self) -> Result<Head<'static>, Error>;
    /// Read the last accepted batch for this producer.
    fn producer(&self, id: &str) -> Result<Option<Sequence>, Error>;
    /// Persist the records, tail, producer state and closure together.
    fn commit(&mut self, batch: Batch<'_>) -> Result<(), Error>;
    /// Return exactly `count` consecutive records following `after`, in order.
    fn range(&self, after: Offset, count: usize) -> Result<Vec<Vec<u8>>, Error>;
    /// Refresh a sliding expiry on a successful read or retry, if configured.
    fn touch(&self) -> Result<(), Error> {
        Ok(())
    }
    /// Remove all records at or before `through` and advance the retention floor.
    fn trim(&mut self, through: Offset) -> Result<(), Error>;
}

/// One ordered page. Its next position belongs to the data actually returned.
#[derive(Debug, PartialEq, Eq)]
pub struct Page {
    pub(crate) format: Format,
    pub(crate) records: Vec<Vec<u8>>,
    pub(crate) next: Offset,
    pub(crate) up_to_date: bool,
    pub(crate) closed: bool,
}

impl Page {
    /// Encoding used by [Self::body].
    pub fn format(&self) -> Format {
        self.format
    }

    /// Records in stream order, with JSON array batches already split.
    pub fn records(&self) -> &[Vec<u8>] {
        &self.records
    }

    /// Resume from this position once the page has been applied.
    pub fn next_offset(&self) -> Offset {
        self.next
    }

    /// Whether the page reached the tail as of this read.
    pub fn up_to_date(&self) -> bool {
        self.up_to_date
    }

    /// True only after delivering the final data of a closed stream.
    pub fn closed(&self) -> bool {
        self.closed
    }

    /// An open live read with no data can wait for a notification or timeout.
    pub fn should_wait(&self) -> bool {
        self.records.is_empty() && !self.closed
    }

    /// Move the page's record buffers into a host without cloning them.
    pub fn into_records(self) -> Vec<Vec<u8>> {
        self.records
    }

    /// Response body for an ordinary successful catch-up read.
    pub fn body(&self) -> Vec<u8> {
        match self.format {
            Format::Binary => self.records.concat(),
            #[cfg(feature = "json")]
            Format::Json => crate::protocol::array(&self.records),
        }
    }
}

/// Synchronous protocol operations over one storage adapter.
pub struct Stream<S> {
    store: S,
}

impl Stream<Memory> {
    /// Start an ephemeral stream for a test or local process.
    pub fn memory(format: Format) -> Self {
        Self::new(Memory::new(format))
    }
}

impl<S: Store> Stream<S> {
    /// Attach to a host-owned store.
    pub fn new(store: S) -> Self {
        Self { store }
    }

    /// Return the storage adapter.
    pub fn into_store(self) -> S {
        self.store
    }

    /// Current tail, retention floor and closure state.
    pub fn head(&self) -> Result<Head<'static>, Error> {
        self.store.head()
    }

    /// Append a batch. A producer retry can refresh expiry without writing records.
    pub fn append(&mut self, input: Append<'_>) -> Result<Receipt, Error> {
        let head = self.head()?;
        let prior = match input.producer {
            Some(producer) => self.store.producer(producer.id)?,
            None => None,
        };
        match head.plan_append(input, prior)? {
            AppendPlan::Duplicate(receipt) => self.store.touch().map(|()| receipt),
            AppendPlan::Write(batch) => {
                let receipt = batch.receipt();
                self.store.commit(batch)?;
                Ok(receipt)
            }
        }
    }

    /// Permanently close a stream without appending data.
    pub fn close(&mut self) -> Result<Receipt, Error> {
        self.append(Append::data(&[]).close())
    }

    /// Read at most `limit` records. A page never splits a record.
    pub fn read(&self, from: Position, limit: usize) -> Result<Page, Error> {
        let plan = self.head()?.plan_read(from, limit)?;
        let records = self.store.range(plan.after(), plan.count())?;
        let page = plan.finish(records)?;
        self.store.touch()?;
        Ok(page)
    }

    /// Advance retention without resetting offsets or producer fences.
    pub fn trim(&mut self, through: Offset) -> Result<(), Error> {
        let head = self.head()?;
        if through <= head.earliest {
            return Ok(());
        }
        head.resolve(Position::After(through))?;
        self.store.trim(through)
    }
}
