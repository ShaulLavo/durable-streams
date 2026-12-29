//! Local HTTP example. All stream decisions and SQLite operations live in the library.
use axum::{
    Router,
    body::to_bytes,
    extract::{Request, State},
    http::{StatusCode, header::HeaderMap},
    response::Response,
};
use durable_streams::server::{Limits, Request as Input, Service, Step};
use rusqlite::Connection;
use std::{
    sync::{Arc, Mutex},
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::{net::TcpListener, sync::watch};
mod live;

#[derive(Clone)]
struct App {
    origin: Arc<str>,
    service: Arc<Mutex<Service>>,
    changes: watch::Sender<()>,
}

fn now() -> i64 {
    let ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis();
    i64::try_from(ms).unwrap_or(i64::MAX)
}

fn fields(headers: &HeaderMap) -> Vec<(&str, &str)> {
    headers
        .iter()
        .filter_map(|(key, value)| Some((key.as_str(), value.to_str().ok()?)))
        .collect()
}

async fn serve(State(app): State<App>, request: Request) -> Result<Response, StatusCode> {
    let (parts, body) = request.into_parts();
    let data = to_bytes(body, Limits::default().body_bytes)
        .await
        .map_err(|_| StatusCode::PAYLOAD_TOO_LARGE)?;
    let path = parts.uri.path();
    let query: Vec<_> =
        form_urlencoded::parse(parts.uri.query().unwrap_or_default().as_bytes()).collect();
    let pairs: Vec<_> = query
        .iter()
        .map(|(k, v)| (k.as_ref(), v.as_ref()))
        .collect();
    let input = Input {
        method: parts.method.as_str(),
        path,
        url: &format!("{}{path}", app.origin),
        headers: &fields(&parts.headers),
        query: &pairs,
        body: &data,
    };
    let mut reader = live::Reader::new(&app, path);
    let step = app
        .request(&input)
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let reply = reader
        .receive(step)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    if reply.changed {
        app.changes.send_replace(());
    }
    let mut output = Response::builder().status(reply.status);
    for (key, value) in reply.headers {
        output = output.header(key, value);
    }
    output
        .body(reader.body(reply.body, reply.follow))
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)
}

impl App {
    fn request(&self, req: &Input<'_>) -> std::io::Result<Step> {
        let mut db = self
            .service
            .lock()
            .map_err(|_| std::io::Error::other("store unavailable"))?;
        db.handle(req, now()).map_err(std::io::Error::other)
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let origin = format!("http://{}", listener.local_addr()?);
    let server = Service::new(Connection::open_in_memory()?)?;
    let app = App {
        origin: origin.clone().into(),
        service: Arc::new(Mutex::new(server)),
        changes: watch::channel(()).0,
    };
    let router = Router::new().fallback(serve).with_state(app);
    println!("{origin}");
    axum::serve(listener, router).await?;
    Ok(())
}
