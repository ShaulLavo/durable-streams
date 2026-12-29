use durable_streams::{
    Offset,
    server::{Failure, Follow, Headers, Mode, Response, Result, Step},
};
use napi::bindgen_prelude::{Either, Uint8Array};
use napi_derive::napi;

#[napi(object)]
pub struct Rejected {
    pub status: u32,
    pub error: String,
    pub headers: Vec<Vec<String>>,
}

fn pairs(headers: Headers) -> Vec<Vec<String>> {
    headers
        .into_iter()
        .map(|(k, v)| vec![k.into(), v])
        .collect()
}

pub fn reply<T>(result: Result<T>) -> napi::Result<Either<T, Rejected>> {
    match result {
        Ok(value) => Ok(Either::A(value)),
        Err(Failure::Store(error)) => Err(napi::Error::from_reason(error.to_string())),
        Err(Failure::Rejected {
            status,
            message,
            headers,
        }) => Ok(Either::B(Rejected {
            status: status.into(),
            error: message.into(),
            headers: pairs(headers),
        })),
    }
}

#[napi(object)]
pub struct Checkpoint {
    pub id: i64,
    pub after: i64,
    pub cursor: String,
    pub events: bool,
}

impl From<Follow> for Checkpoint {
    fn from(value: Follow) -> Self {
        Self {
            id: value.id,
            after: value.after.index(),
            cursor: value.cursor.to_string(),
            events: value.mode == Mode::Events,
        }
    }
}

impl Checkpoint {
    pub fn follow(self) -> napi::Result<Follow> {
        let after =
            Offset::from_index(self.after).map_err(|e| napi::Error::from_reason(e.to_string()))?;
        let cursor = self
            .cursor
            .parse()
            .map_err(|_| napi::Error::from_reason("Invalid cursor"))?;
        let mode = if self.events {
            Mode::Events
        } else {
            Mode::LongPoll
        };
        Ok(Follow {
            id: self.id,
            after,
            cursor,
            mode,
        })
    }
}

#[napi(object)]
pub struct Outgoing {
    pub status: u32,
    pub headers: Vec<Vec<String>>,
    pub body: Uint8Array,
    pub follow: Option<Checkpoint>,
    pub changed: bool,
}

impl From<Response> for Outgoing {
    fn from(value: Response) -> Self {
        Self {
            status: value.status.into(),
            headers: pairs(value.headers),
            body: value.body.into(),
            follow: value.follow.map(Into::into),
            changed: value.changed,
        }
    }
}

#[napi(object)]
pub struct Waiting {
    pub wait: Checkpoint,
}
pub type Delivery = Either<Outgoing, Waiting>;

pub fn deliver(step: Step) -> Delivery {
    match step {
        Step::Send(out) => Either::A(out.into()),
        Step::Wait(next) => Either::B(Waiting { wait: next.into() }),
    }
}
