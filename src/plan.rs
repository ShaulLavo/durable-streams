#[cfg(feature = "alloc")]
use crate::Page;
use crate::{Append, Batch, Error, Format, Head, Offset, Position, Receipt, Sequence};
#[cfg(feature = "alloc")]
use alloc::vec::Vec;

/// Result of a pure append decision. Only a new batch requires a write.
#[derive(Debug)]
#[must_use]
pub enum AppendPlan<'a> {
    /// The producer's request has already succeeded.
    Duplicate(Receipt),
    /// Commit this entire change or none of it.
    Write(Batch<'a>),
}

impl<'a> Batch<'a> {
    /// Encoded records borrowed from the original payload, in stream order.
    pub fn records(&self) -> &[&'a [u8]] {
        self.records.as_slice()
    }

    /// Acknowledge this receipt only if the host commits the planned change.
    pub fn receipt(&self) -> Receipt {
        Receipt {
            tail: self.tail,
            duplicate: false,
            closed: self.close,
        }
    }
}

/// An immutable selection from a consistent snapshot. This contains no I/O
/// resources and can be held across a host-managed asynchronous read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[must_use]
pub struct ReadPlan {
    format: Format,
    after: Offset,
    count: usize,
    next: Offset,
    up_to_date: bool,
    closed: bool,
}

impl ReadPlan {
    /// Exclusive lower bound, including when the caller requested `now`.
    pub fn after(self) -> Offset {
        self.after
    }

    /// Number of complete records to retrieve in ascending order.
    pub fn count(self) -> usize {
        self.count
    }

    /// Last included offset, valid after complete delivery only.
    pub fn next(self) -> Offset {
        self.next
    }

    /// True when no more records were available in the snapshot.
    pub fn up_to_date(self) -> bool {
        self.up_to_date
    }

    /// True at the final position of a closed stream.
    pub fn closed(self) -> bool {
        self.closed
    }

    /// For a live request, wait and recheck from [Self::after] if true.
    pub fn should_wait(self) -> bool {
        self.count == 0 && !self.closed
    }

    /// Complete the read with exactly the planned range. Never checkpoint an
    /// incomplete page. The host must verify continuity and encoding.
    #[cfg(feature = "alloc")]
    pub fn finish(self, records: Vec<Vec<u8>>) -> Result<Page, Error> {
        if records.len() != self.count {
            return Err(Error::Inconsistent);
        }
        Ok(Page {
            format: self.format,
            records,
            next: self.next,
            up_to_date: self.up_to_date,
            closed: self.closed,
        })
    }
}

impl Head<'_> {
    pub(crate) fn validate(&self) -> Result<(), Error> {
        if self.earliest > self.tail || (!self.closed && self.closed_by.is_some()) {
            return Err(Error::Inconsistent);
        }
        Ok(())
    }

    /// Decide how to page a read without touching storage. For an async host,
    /// fetch the range under the same snapshot and pass it to `ReadPlan::finish`.
    pub fn plan_read(&self, from: Position, limit: usize) -> Result<ReadPlan, Error> {
        if limit == 0 {
            return Err(Error::InvalidLimit);
        }
        let after = self.resolve(from)?;
        let available = usize::try_from(self.tail.index() - after.index()).unwrap_or(usize::MAX);
        let count = available.min(limit);
        let next = after.advance(count)?;
        let up_to_date = next == self.tail;
        Ok(ReadPlan {
            format: self.format,
            after,
            count,
            next,
            up_to_date,
            closed: up_to_date && self.closed,
        })
    }

    /// Validate against the stored sequence for this exact stream and producer.
    /// Hold a write transaction across lookup, planning and storage, or compare
    /// the observed state at commit and re-plan if it changed.
    pub fn plan_append<'a>(
        &self,
        input: Append<'a>,
        prior: Option<Sequence>,
    ) -> Result<AppendPlan<'a>, Error> {
        self.validate()?;
        if self.closed {
            return self.closed_plan(input, prior);
        }
        if let Some(p) = input.producer
            && p.duplicate(prior)?
        {
            return Ok(self.duplicate());
        }
        if let (Some(seq), Some(last)) = (input.seq, &self.last_seq)
            && seq.as_bytes() <= last.as_bytes()
        {
            return Err(Error::SequenceConflict);
        }
        let records = self.format.records(input)?;
        Ok(AppendPlan::Write(Batch {
            previous: self.tail,
            tail: self.tail.advance(records.as_slice().len())?,
            records,
            producer: input.producer,
            seq: input.seq,
            close: input.close,
        }))
    }

    fn duplicate(&self) -> AppendPlan<'static> {
        AppendPlan::Duplicate(Receipt {
            tail: self.tail,
            duplicate: true,
            closed: self.closed,
        })
    }

    fn closed_plan(
        &self,
        input: Append<'_>,
        prior: Option<Sequence>,
    ) -> Result<AppendPlan<'static>, Error> {
        if let (Some(producer), Some(last)) = (input.producer, prior)
            && producer.sequence.epoch < last.epoch
        {
            return Err(Error::Fenced {
                current: last.epoch,
            });
        }
        let duplicate = match input.producer {
            Some(p) => {
                self.closed_by.as_ref().is_some_and(|id| *id == p.id) && prior == Some(p.sequence)
            }
            None => input.close && input.body.is_empty(),
        };
        if duplicate {
            return Ok(self.duplicate());
        }
        Err(Error::Closed { tail: self.tail })
    }
}
