use crate::{App, now};
use axum::body::Body;
use durable_streams::server::{Follow, Response, Step};
use futures_util::{StreamExt, stream};
use std::io;
use tokio::{
    sync::watch,
    time::{Duration, Instant, timeout},
};

pub struct Reader {
    app: App,
    path: String,
    changed: watch::Receiver<()>,
}

impl Reader {
    pub fn new(app: &App, path: &str) -> Self {
        Self {
            app: app.clone(),
            path: path.into(),
            changed: app.changes.subscribe(),
        }
    }

    fn resume(&self, follow: Follow, expired: bool) -> io::Result<Step> {
        let mut service = self
            .app
            .service
            .lock()
            .map_err(|_| io::Error::other("store unavailable"))?;
        service
            .resume(&self.path, follow, now(), expired)
            .map_err(io::Error::other)
    }

    pub async fn receive(&mut self, mut step: Step) -> io::Result<Response> {
        let deadline = Instant::now() + Duration::from_millis(2500);
        loop {
            let follow = match step {
                Step::Send(response) => return Ok(response),
                Step::Wait(follow) => follow,
            };
            let delay = deadline
                .saturating_duration_since(Instant::now())
                .min(Duration::from_secs(1));
            let _ = timeout(delay, self.changed.changed()).await;
            step = self.resume(follow, Instant::now() >= deadline)?;
        }
    }

    pub fn body(self, initial: Vec<u8>, next: Option<Follow>) -> Body {
        let Some(checkpoint) = next else {
            return Body::from(initial);
        };
        let first = stream::once(async move { Ok::<_, io::Error>(initial) });
        let tail = stream::try_unfold(Some((self, checkpoint)), next_chunk);
        Body::from_stream(first.chain(tail))
    }
}

type State = Option<(Reader, Follow)>;

async fn next_chunk(state: State) -> io::Result<Option<(Vec<u8>, State)>> {
    let Some((mut reader, follow)) = state else {
        return Ok(None);
    };
    let reply = reader.receive(reader.resume(follow, false)?).await?;
    if reply.status != 200 {
        return Ok(None);
    }
    Ok(Some((reply.body, reply.follow.map(|next| (reader, next)))))
}
