use crate::Error;

/// Last accepted producer batch. Sequence numbers count batches, not rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Sequence {
    /// Session of a specific producer.
    pub epoch: u64,
    /// Monotonic batch number within the epoch.
    pub seq: u64,
}

/// Identifies a retryable batch within one stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Producer<'a> {
    /// Stable identifier across restarts.
    pub(crate) id: &'a str,
    /// Position of this batch.
    pub(crate) sequence: Sequence,
}

impl<'a> Producer<'a> {
    /// The wire protocol requires nonempty IDs and JavaScript-safe integers.
    pub fn new(id: &'a str, epoch: u64, seq: u64) -> Result<Self, Error> {
        let producer = Self {
            id,
            sequence: Sequence { epoch, seq },
        };
        producer.validate()?;
        Ok(producer)
    }

    /// Stable identity used for looking up the producer's last batch.
    pub fn id(self) -> &'a str {
        self.id
    }

    /// Counters already checked by [Self::new].
    pub fn sequence(self) -> Sequence {
        self.sequence
    }

    fn validate(self) -> Result<(), Error> {
        const MAX: u64 = (1 << 53) - 1;
        if self.id.trim().is_empty() || self.sequence.epoch > MAX || self.sequence.seq > MAX {
            return Err(Error::InvalidProducer);
        }
        Ok(())
    }

    pub(crate) fn duplicate(self, previous: Option<Sequence>) -> Result<bool, Error> {
        let Sequence { epoch, seq } = self.sequence;
        let Some(last) = previous else {
            return first(seq);
        };
        if epoch < last.epoch {
            return Err(Error::Fenced {
                current: last.epoch,
            });
        }
        if epoch > last.epoch {
            return first(seq);
        }
        if seq <= last.seq {
            return Ok(true);
        }
        let expected = last.seq + 1;
        if seq != expected {
            return Err(Error::Gap {
                expected,
                received: seq,
            });
        }
        Ok(false)
    }
}

fn first(seq: u64) -> Result<bool, Error> {
    if seq != 0 {
        return Err(Error::InvalidProducer);
    }
    Ok(false)
}
