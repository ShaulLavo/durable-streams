//! Durable worker behavior exercised in a native Rust process.
#![cfg(all(feature = "subscriptions", feature = "sqlite"))]
use durable_streams::{
    Append,
    server::{
        Create, Failure, Request, Service,
        subscriptions::{Mount, SCHEMA, Wake},
    },
};
use rusqlite::Connection;
use serde_json::{Value, json};
type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const BASE: &str = "https://example.org/log/";
const ROOT: &str = "/log/";
const SUB: &str = "/log/__ds/subscriptions/changes";
const TOKEN: &str = "test-only-fake-token-000000000000000";

fn worker() -> Result<Service> {
    let mut service = Service::new(Connection::open_in_memory()?)?;
    service.transaction(0, |db, s| {
        db.execute_batch(SCHEMA)?;
        s.create(
            "/log/wake",
            Create {
                content_type: Some("application/json"),
                ..Create::default()
            },
        )?;
        Ok(())
    })?;
    Ok(service)
}

fn call<'a>(method: &'a str, path: &'a str, body: &'a str) -> Request<'a> {
    Request {
        method,
        path,
        body: body.as_bytes(),
        ..Request::default()
    }
}

#[test]
fn explicit_and_glob_membership_survive_discovery_and_restart() -> Result<()> {
    let mut service = worker()?;
    let config = r#"{"type":"pull-wake","pattern":"org/**/notes/*","streams":["manual","manual"],"wake_stream":"wake"}"#;
    let mount = Mount::new(BASE, ROOT);
    service.transaction(1, |_, s| {
        s.create(
            "/log/org/notes/old",
            Create {
                body: b"history",
                ..Create::default()
            },
        )?;
        let hub = s.subscriptions(mount);
        assert_eq!(hub.control(&call("PUT", SUB, config), "")?.status, 201);
        assert_eq!(hub.control(&call("PUT", SUB, config), "")?.status, 200);
        assert!(hub.due()?.is_empty());
        Ok(())
    })?;
    let mut service = Service::new(service.into_connection())?;
    service.transaction(2, |_, s| {
        s.create(
            "/log/org/a/b/notes/new",
            Create {
                body: b"work",
                ..Create::default()
            },
        )?;
        let hub = s.subscriptions(mount);
        assert_eq!(hub.due()?, ["changes"]);
        assert!(matches!(
            hub.prepare("changes", "w1", "")?,
            Some(Wake::Pull(_))
        ));
        Ok(())
    })?;
    let claim = service.transaction(3, |_, s| {
        let req = call(
            "POST",
            "/log/__ds/subscriptions/changes/claim",
            r#"{"worker":"app"}"#,
        );
        s.subscriptions(mount).control(&req, TOKEN)
    })?;
    let result: Value = serde_json::from_slice(&claim.body)?;
    let links = result["streams"].as_array().ok_or("missing streams")?;
    assert_eq!(links.len(), 3);
    assert_eq!(links.iter().filter(|v| v["has_pending"] == true).count(), 1);
    assert_eq!(result["generation"], 1);
    Ok(())
}

#[test]
fn terminal_webhook_ack_only_covers_the_delivered_snapshot() -> Result<()> {
    let mut service = worker()?;
    let target = "https://worker.example.org/hook";
    let destinations = [target.into()];
    let mount = Mount {
        key_id: Some("ds_test"),
        destinations: &destinations,
        ..Mount::new(BASE, ROOT)
    };
    let config =
        json!({"type":"webhook","pattern":"events/*","webhook":{"url":target}}).to_string();
    let first = service.transaction(1, |_, s| {
        let hub = s.subscriptions(mount);
        hub.control(&call("PUT", SUB, &config), "")?;
        s.create(
            "/log/events/1",
            Create {
                body: b"first",
                ..Create::default()
            },
        )?;
        hub.prepare("changes", "w1", TOKEN)
    })?;
    let Some(Wake::Webhook(job)) = first else {
        panic!("expected webhook")
    };
    let sent: Value = serde_json::from_str(&job.body)?;
    assert_eq!(sent["wake_id"], "w1");
    service.transaction(2, |_, s| {
        s.append("/log/events/1", Append::data(b"second").into())?;
        let hub = s.subscriptions(mount);
        hub.completed("changes", "w1")?;
        assert_eq!(hub.due()?, ["changes"]);
        assert!(matches!(
            hub.prepare("changes", "w2", TOKEN)?,
            Some(Wake::Webhook(_))
        ));
        hub.completed("changes", "w1")?;
        Ok(())
    })?;
    let ack = service.transaction(3, |_, s| {
        let hub = s.subscriptions(mount);
        hub.control(
            &call(
                "POST",
                "/log/__ds/subscriptions/changes/callback",
                r#"{"wake_id":"w1","generation":1,"done":true}"#,
            ),
            "",
        )
    });
    assert!(matches!(
        ack,
        Err(Failure::Rejected {
            status: 409,
            message: "FENCED",
            ..
        })
    ));
    Ok(())
}
