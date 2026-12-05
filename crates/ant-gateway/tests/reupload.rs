//! `PUT /stewardship/{reference}`: re-upload content with another
//! batch's stamps (bee's `steward.Reupload`; how pinned content moves to
//! a new batch, issue #348). The gateway walks the tree over
//! `GetChunkRaw` and pushes every chunk with `PushChunk` / `PushSoc`, so
//! these tests drive it against a fake node loop that serves a fixture
//! store and records the pushes.

mod common;

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use ant_control::{ControlAck, ControlCommand};
use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use common::{body_bytes, router_with_dispatcher, send};
use serde_json::Value;

/// The batch the node can stamp with.
const BATCH: [u8; 32] = [0xb1; 32];
/// A batch the node has no issuer for.
const UNKNOWN_BATCH: [u8; 32] = [0xb2; 32];
/// Stands for a node without stamp issuers.
const NO_ISSUERS: [u8; 32] = [0x00; 32];

/// One push the fake node saw.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Push {
    address: [u8; 32],
    soc: bool,
    batch_id: [u8; 32],
    require_deep: bool,
    direct: bool,
    presigned: bool,
}

#[derive(Default)]
struct Node {
    chunks: HashMap<[u8; 32], Vec<u8>>,
    pushes: Mutex<Vec<Push>>,
    /// Errors a chunk's next pushes answer, one per push, before it
    /// succeeds.
    fail_next: Mutex<HashMap<[u8; 32], Vec<String>>>,
    /// Chunks whose every push fails with this message.
    fail_always: HashMap<[u8; 32], String>,
    /// Chunks the store doesn't hold.
    missing: HashSet<[u8; 32]>,
}

impl Node {
    fn push(&self, push: Push) -> ControlAck {
        let address = push.address;
        self.pushes.lock().unwrap().push(push);
        if let Some(m) = self.fail_always.get(&address) {
            return ControlAck::Error { message: m.clone() };
        }
        if let Some(queue) = self.fail_next.lock().unwrap().get_mut(&address) {
            if !queue.is_empty() {
                return ControlAck::Error {
                    message: queue.remove(0),
                };
            }
        }
        ControlAck::ChunkUploaded {
            reference: format!("0x{}", hex::encode(address)),
        }
    }

    fn pushes(&self) -> Vec<Push> {
        self.pushes.lock().unwrap().clone()
    }
}

fn router(node: Arc<Node>) -> axum::Router {
    router_with_dispatcher(move |cmd| {
        let node = node.clone();
        async move {
            match cmd {
                ControlCommand::StampedChunk { batch_id, ack, .. } => {
                    let reply = if batch_id == NO_ISSUERS {
                        ControlAck::Error {
                            message: "uploads not configured: node has no stamp issuers".into(),
                        }
                    } else if batch_id == UNKNOWN_BATCH {
                        ControlAck::Error {
                            message: format!("issuer does not exist: 0x{}", hex::encode(batch_id)),
                        }
                    } else {
                        ControlAck::StampedChunk { stamp: None }
                    };
                    let _ = ack.send(reply);
                }
                ControlCommand::GetChunkRaw { reference, ack, .. } => {
                    let reply = match node.chunks.get(&reference) {
                        Some(wire) if !node.missing.contains(&reference) => {
                            ControlAck::Bytes { data: wire.clone() }
                        }
                        _ => ControlAck::NotFound {
                            message: format!("chunk {} not found", hex::encode(reference)),
                        },
                    };
                    let _ = ack.send(reply);
                }
                ControlCommand::PushChunk {
                    wire,
                    batch_id,
                    stamp,
                    require_deep,
                    direct,
                    ack,
                    ..
                } => {
                    let mut span = [0u8; 8];
                    span.copy_from_slice(&wire[..8]);
                    let address = ant_crypto::bmt::bmt_hash_with_span(&span, &wire[8..]).unwrap();
                    let reply = node.push(Push {
                        address,
                        soc: false,
                        batch_id,
                        require_deep,
                        direct,
                        presigned: stamp.is_some(),
                    });
                    let _ = ack.send(reply);
                }
                ControlCommand::PushSoc {
                    address,
                    batch_id,
                    stamp,
                    direct,
                    ack,
                    ..
                } => {
                    let reply = node.push(Push {
                        address,
                        soc: true,
                        batch_id,
                        require_deep: false,
                        direct,
                        presigned: stamp.is_some(),
                    });
                    let _ = ack.send(reply);
                }
                other => panic!("unexpected command {other:?}"),
            }
        }
    })
}

/// A one-file site at redundancy level 1: the manifest's chunks, the
/// file's leaves, its interior root and its parity chunks.
struct Site {
    root: [u8; 32],
    chunks: HashMap<[u8; 32], Vec<u8>>,
    /// The file's own chunks (not the manifest's).
    file: Vec<[u8; 32]>,
    /// The file's root chunk (an interior node).
    file_root: [u8; 32],
}

fn site() -> Site {
    let data: Vec<u8> = (0..20_000u32).map(|i| (i * 7 % 251) as u8).collect();
    let split = ant_retrieval::split_bytes_with_redundancy(&data, 1);
    let manifest =
        ant_retrieval::build_single_file_manifest("index.html", Some("text/html"), split.root)
            .unwrap();
    let mut chunks = HashMap::new();
    let mut file = Vec::new();
    for c in &split.chunks {
        file.push(c.address);
        chunks.insert(c.address, c.wire.clone());
    }
    chunks.insert(split.root, split.root_wire.clone());
    if !file.contains(&split.root) {
        file.push(split.root);
    }
    for c in &manifest.chunks {
        chunks.insert(c.address, c.wire.clone());
    }
    Site {
        root: manifest.root,
        chunks,
        file,
        file_root: split.root,
    }
}

/// A signed single-owner chunk: `(address, wire)`.
fn soc(payload: &[u8]) -> ([u8; 32], Vec<u8>) {
    let secret = [0x18; 32];
    let id = [0xa8; 32];
    let sk = k256::ecdsa::SigningKey::from_bytes(&secret.into()).unwrap();
    let owner = ant_crypto::ethereum_address_from_public_key(&k256::ecdsa::VerifyingKey::from(&sk));
    let (inner_addr, inner_wire) = ant_crypto::cac_new(payload).unwrap();
    let mut digest_input = [0u8; 64];
    digest_input[..32].copy_from_slice(&id);
    digest_input[32..].copy_from_slice(&inner_addr);
    let sig =
        ant_crypto::sign_handshake_data(&secret, &ant_crypto::keccak256(&digest_input)).unwrap();
    let mut addr_input = [0u8; 52];
    addr_input[..32].copy_from_slice(&id);
    addr_input[32..].copy_from_slice(&owner);
    let mut wire = id.to_vec();
    wire.extend_from_slice(&sig);
    wire.extend_from_slice(&inner_wire);
    (ant_crypto::keccak256(&addr_input), wire)
}

fn put(reference: [u8; 32], batch: [u8; 32], tag: Option<u32>) -> Request<Body> {
    let mut b = Request::builder()
        .method(Method::PUT)
        .uri(format!("/stewardship/{}", hex::encode(reference)))
        .header("swarm-postage-batch-id", hex::encode(batch));
    if let Some(uid) = tag {
        b = b.header("swarm-tag", uid.to_string());
    }
    b.body(Body::empty()).unwrap()
}

async fn json(resp: axum::response::Response) -> Value {
    serde_json::from_slice(&body_bytes(resp).await).unwrap()
}

async fn new_tag(router: &axum::Router) -> u32 {
    let resp = send(
        router.clone(),
        Request::builder()
            .method(Method::POST)
            .uri("/tags")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(resp.status(), StatusCode::CREATED);
    json(resp).await["uid"].as_u64().unwrap() as u32
}

async fn tag(router: &axum::Router, uid: u32) -> Value {
    let resp = send(
        router.clone(),
        Request::builder()
            .uri(format!("/tags/{uid}"))
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    json(resp).await
}

#[tokio::test]
async fn pushes_every_chunk_of_a_site_like_an_upload_and_reports_progress_on_the_tag() {
    let site = site();
    let node = Arc::new(Node {
        chunks: site.chunks.clone(),
        ..Node::default()
    });
    let router = router(node.clone());
    let uid = new_tag(&router).await;

    let resp = send(router.clone(), put(site.root, BATCH, Some(uid))).await;
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.headers()["swarm-tag"], uid.to_string().as_str());
    assert_eq!(
        json(resp).await,
        serde_json::json!({"code": 200, "message": "OK"})
    );

    let pushes = node.pushes();
    let pushed: HashSet<[u8; 32]> = pushes.iter().map(|p| p.address).collect();
    let all: HashSet<[u8; 32]> = site.chunks.keys().copied().collect();
    assert_eq!(
        pushed, all,
        "every chunk of the manifest and the file, parity included"
    );
    assert_eq!(pushes.len(), all.len(), "each chunk once");
    assert!(
        site.file.len() > 3,
        "the file has leaves, a root and parity chunks"
    );
    for p in &pushes {
        assert_eq!(p.batch_id, BATCH);
        assert!(!p.soc && !p.presigned && !p.direct, "{p:?}");
        assert!(p.require_deep, "a deep receipt, as upload jobs want");
    }

    let t = tag(&router, uid).await;
    let n = all.len() as u64;
    assert_eq!(t["split"], n);
    assert_eq!(t["stored"], n);
    assert_eq!(t["sent"], n);
    assert_eq!(t["synced"], n);
    assert_eq!(t["address"], hex::encode(site.root));
}

#[tokio::test]
async fn a_single_owner_chunk_goes_out_as_a_soc() {
    let (address, wire) = soc(b"feed update");
    let node = Arc::new(Node {
        chunks: HashMap::from([(address, wire)]),
        ..Node::default()
    });
    let resp = send(router(node.clone()), put(address, BATCH, None)).await;
    assert_eq!(resp.status(), StatusCode::OK);
    let pushes = node.pushes();
    assert_eq!(pushes.len(), 1);
    assert!(pushes[0].soc);
    assert_eq!(pushes[0].address, address);
    assert_eq!(pushes[0].batch_id, BATCH);
}

#[tokio::test(start_paused = true)]
async fn a_failed_push_is_retried_until_it_lands() {
    let site = site();
    let leaf = site.file[0];
    let node = Arc::new(Node {
        chunks: site.chunks.clone(),
        fail_next: Mutex::new(HashMap::from([(
            leaf,
            vec![
                "pushsync: exhausted pushsync peers (last: could not push chunk)".to_string(),
                "relay unreachable: connection reset".to_string(),
            ],
        )])),
        ..Node::default()
    });
    let resp = send(router(node.clone()), put(site.root, BATCH, None)).await;
    assert_eq!(resp.status(), StatusCode::OK);
    let tries = node.pushes().iter().filter(|p| p.address == leaf).count();
    assert_eq!(tries, 3);
}

#[tokio::test(start_paused = true)]
async fn a_chunk_that_never_lands_is_counted_and_the_rest_still_go_out() {
    let site = site();
    let leaf = site.file[1];
    let node = Arc::new(Node {
        chunks: site.chunks.clone(),
        fail_always: HashMap::from([(leaf, "pushsync: no receipt".to_string())]),
        ..Node::default()
    });
    let resp = send(router(node.clone()), put(site.root, BATCH, None)).await;
    assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
    let total = site.chunks.len();
    let message = json(resp).await["message"].as_str().unwrap().to_string();
    assert_eq!(
        message,
        format!(
            "re-upload failed: 1 of {total} chunks not pushed (first: {}: pushsync: no receipt)",
            hex::encode(leaf)
        )
    );
    let pushes = node.pushes();
    assert_eq!(
        pushes.iter().filter(|p| p.address == leaf).count(),
        4,
        "1 + 3 retries"
    );
    let others: HashSet<[u8; 32]> = pushes
        .iter()
        .map(|p| p.address)
        .filter(|a| *a != leaf)
        .collect();
    assert_eq!(others.len(), total - 1);
}

#[tokio::test]
async fn a_batch_that_cannot_stamp_stops_the_re_upload() {
    let site = site();
    let node = Arc::new(Node {
        chunks: site.chunks.clone(),
        fail_always: site
            .chunks
            .keys()
            .map(|a| {
                (
                    *a,
                    format!(
                        "batch 0x{} saturated: collision bucket full at depth 17 on an immutable batch",
                        hex::encode(BATCH)
                    ),
                )
            })
            .collect(),
        ..Node::default()
    });
    let resp = send(router(node.clone()), put(site.root, BATCH, None)).await;
    assert_eq!(resp.status(), StatusCode::PAYMENT_REQUIRED);
    assert!(
        node.pushes().len() <= 32,
        "no retries, and nothing past the pushes already in flight"
    );
}

#[tokio::test]
async fn a_relay_quota_that_is_spent_stops_the_re_upload() {
    let site = site();
    let node = Arc::new(Node {
        chunks: site.chunks.clone(),
        fail_always: site
            .chunks
            .keys()
            .map(|a| {
                (
                    *a,
                    "relay refused (UNAVAILABLE): daily quota for this batch is used up"
                        .to_string(),
                )
            })
            .collect(),
        ..Node::default()
    });
    let resp = send(router(node), put(site.root, BATCH, None)).await;
    assert_eq!(resp.status(), StatusCode::PAYMENT_REQUIRED);
}

#[tokio::test]
async fn an_unknown_batch_is_refused_before_the_walk() {
    let site = site();
    let node = Arc::new(Node {
        chunks: site.chunks.clone(),
        ..Node::default()
    });
    let resp = send(router(node.clone()), put(site.root, UNKNOWN_BATCH, None)).await;
    assert_eq!(resp.status(), StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(
        json(resp).await["message"],
        "batch not usable yet or does not exist"
    );
    assert_eq!(node.pushes(), Vec::<Push>::new());

    let resp = send(router(node.clone()), put(site.root, NO_ISSUERS, None)).await;
    assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(node.pushes(), Vec::<Push>::new());
}

#[tokio::test]
async fn a_missing_interior_chunk_fails_the_walk_and_nothing_is_pushed() {
    let site = site();
    let node = Arc::new(Node {
        chunks: site.chunks.clone(),
        missing: HashSet::from([site.file_root]),
        ..Node::default()
    });
    let resp = send(router(node.clone()), put(site.root, BATCH, None)).await;
    assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
    let message = json(resp).await["message"].as_str().unwrap().to_string();
    assert!(
        message.starts_with("re-upload failed: traversal"),
        "{message}"
    );
    assert_eq!(node.pushes(), Vec::<Push>::new());
}

#[tokio::test]
async fn a_missing_leaf_is_counted_and_the_rest_still_go_out() {
    let site = site();
    // A leaf of the file: the walk lists it without reading it.
    let leaf = *site.file.iter().find(|a| **a != site.file_root).unwrap();
    let node = Arc::new(Node {
        chunks: site.chunks.clone(),
        missing: HashSet::from([leaf]),
        ..Node::default()
    });
    let resp = send(router(node.clone()), put(site.root, BATCH, None)).await;
    assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
    let message = json(resp).await["message"].as_str().unwrap().to_string();
    assert!(message.contains("1 of"), "{message}");
    assert!(
        message.contains("not held locally or retrievable"),
        "{message}"
    );
    assert_eq!(node.pushes().len(), site.chunks.len() - 1);
}

#[tokio::test]
async fn an_unknown_tag_is_404() {
    let site = site();
    let node = Arc::new(Node {
        chunks: site.chunks.clone(),
        ..Node::default()
    });
    let resp = send(router(node.clone()), put(site.root, BATCH, Some(4242))).await;
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    assert_eq!(node.pushes(), Vec::<Push>::new());
}
