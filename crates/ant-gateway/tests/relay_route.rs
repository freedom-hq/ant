//! `PUT` / `DELETE /v0/storage/{batch}/relay` (relay upload mode, issue
//! #345): the route hands the node a `SetBatchRelay`, maps its answer, and
//! refuses web pages like the spending routes.

mod common;

use std::sync::{Arc, Mutex};

use ant_control::{ControlAck, ControlCommand, GatewayActivity, StatusSnapshot};
use ant_gateway::testkit::{build_router, GatewayHandle};
use ant_gateway::{CorsConfig, GatewayChainState, TagRegistry};
use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use axum::Router;
use common::{body_bytes, send, test_identity, TEST_ACT_SECRET};
use serde_json::Value;
use tokio::sync::{mpsc, watch};

/// What the fake node was asked: (batch, relay).
type Seen = Arc<Mutex<Vec<([u8; 32], Option<String>)>>>;

const UNKNOWN: [u8; 32] = [0xee; 32];

/// A router whose node answers `SetBatchRelay` the way the real one does
/// for a registered batch, and refuses [`UNKNOWN`] and non-relay URLs.
fn router() -> (Router, Seen) {
    let (status_tx, status_rx) = watch::channel(StatusSnapshot::default());
    Box::leak(Box::new(status_tx));
    let (cmd_tx, mut cmd_rx) = mpsc::channel::<ControlCommand>(8);
    let seen = Seen::default();
    let recorded = seen.clone();
    tokio::spawn(async move {
        while let Some(cmd) = cmd_rx.recv().await {
            if let ControlCommand::SetBatchRelay {
                batch_id,
                relay,
                ack,
            } = cmd
            {
                recorded.lock().unwrap().push((batch_id, relay.clone()));
                let reply = if batch_id == UNKNOWN {
                    ControlAck::Error {
                        message: format!("batch 0x{} is not registered", hex::encode(batch_id)),
                    }
                } else if relay.as_deref().is_some_and(|r| !r.starts_with("wss://")) {
                    ControlAck::Error {
                        message: "invalid relay URL: the scheme must be wss://".into(),
                    }
                } else {
                    ControlAck::Ok {
                        message: "ok".into(),
                    }
                };
                let _ = ack.send(reply);
            }
        }
    });
    let handle = GatewayHandle {
        agent: Arc::new("antd/test".to_string()),
        api_version: Arc::new("7.2.0".to_string()),
        identity: Arc::new(test_identity()),
        status: status_rx,
        commands: cmd_tx,
        activity: GatewayActivity::new(),
        tags: Arc::new(TagRegistry::new()),
        cors: Arc::new(CorsConfig::default()),
        hosts: Arc::default(),
        chain_state: GatewayChainState {
            light_mode: true,
            chain: None,
        }
        .preset(),
        act_secret: Arc::new(TEST_ACT_SECRET),
        on_batch_bought: None,
        on_chequebook_refused: None,
        cache: None,
        relay: None,
    };
    (build_router(handle), seen)
}

async fn call(
    router: &Router,
    method: Method,
    uri: &str,
    body: &str,
    headers: &[(&str, &str)],
) -> (StatusCode, Value) {
    let mut req = Request::builder()
        .method(method)
        .uri(uri)
        .header("content-type", "application/json");
    for (k, v) in headers {
        req = req.header(*k, *v);
    }
    let resp = send(
        router.clone(),
        req.body(Body::from(body.to_string())).unwrap(),
    )
    .await;
    let status = resp.status();
    let bytes = body_bytes(resp).await;
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

#[tokio::test]
async fn sets_and_clears_a_batch_relay() {
    let (router, seen) = router();
    let id = "ab".repeat(32);
    let uri = format!("/v0/storage/{id}/relay");
    let relay = "wss://relay.example/chunks/stream";

    let (status, body) = call(
        &router,
        Method::PUT,
        &uri,
        &format!(r#"{{"relay":"{relay}"}}"#),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["batchID"], id);
    assert_eq!(body["relay"], relay);

    let (status, body) = call(&router, Method::DELETE, &uri, "", &[]).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["relay"], Value::Null);

    assert_eq!(
        *seen.lock().unwrap(),
        vec![([0xab; 32], Some(relay.to_string())), ([0xab; 32], None)]
    );
}

#[tokio::test]
async fn maps_the_nodes_refusals() {
    let (router, _) = router();
    let unknown = format!("/v0/storage/{}/relay", hex::encode(UNKNOWN));
    let body = r#"{"relay":"wss://relay.example/chunks/stream"}"#;
    assert_eq!(
        call(&router, Method::PUT, &unknown, body, &[]).await.0,
        StatusCode::NOT_FOUND
    );

    let known = format!("/v0/storage/{}/relay", "ab".repeat(32));
    let plain = r#"{"relay":"ws://relay.example/chunks/stream"}"#;
    assert_eq!(
        call(&router, Method::PUT, &known, plain, &[]).await.0,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        call(&router, Method::PUT, &known, "not json", &[]).await.0,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        call(&router, Method::PUT, &known, r#"{"url":"x"}"#, &[])
            .await
            .0,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        call(&router, Method::PUT, "/v0/storage/zz/relay", body, &[])
            .await
            .0,
        StatusCode::BAD_REQUEST
    );
}

#[tokio::test]
async fn refuses_web_pages() {
    let (router, seen) = router();
    let uri = format!("/v0/storage/{}/relay", "ab".repeat(32));
    let body = r#"{"relay":"wss://evil.example/chunks/stream"}"#;
    for headers in [
        &[("origin", "https://evil.example")][..],
        &[("sec-fetch-site", "cross-site")][..],
        &[("origin", "null")][..],
    ] {
        assert_eq!(
            call(&router, Method::PUT, &uri, body, headers).await.0,
            StatusCode::FORBIDDEN,
            "{headers:?}"
        );
    }
    assert!(
        seen.lock().unwrap().is_empty(),
        "a web page reached the node"
    );
}
