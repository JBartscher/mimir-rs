//! Wire regressions for dskit/kv/etcd/etcd.go and go.etcd.io/etcd/client/v3/{client,watch}.go.
use std::collections::VecDeque;
use std::convert::Infallible;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use axum::{body::Body, extract::Request, response::IntoResponse, routing::post, Router};
use bytes::{Buf, BufMut, Bytes};
use futures::{stream, StreamExt};
use mimir_common::services::ServiceContext;
use mimir_config::{EtcdConfig, GoDuration};
use mimir_proto::ringpb::Desc;
use parking_lot::Mutex;
use prost::Message;
use mimir_common::backoff::BackoffConfig;
use tokio::net::TcpListener;
use tokio::time::timeout;
use tokio_stream::wrappers::UnboundedReceiverStream;
use tonic::{
    codec::{DecodeBuf, Decoder, EncodeBuf, Encoder, Streaming},
    server::Grpc,
    transport::Server,
    Code, Status,
};

use super::{rpc::Rpc, wire, Backend, EtcdKv};
use crate::kv::{CasOutcome, Codec, KvClient, ProtoSnappyCodec, StringCodec};

const RANGE: &str = "/etcdserverpb.KV/Range";
const TXN: &str = "/etcdserverpb.KV/Txn";
const DELETE: &str = "/etcdserverpb.KV/DeleteRange";
const WATCH: &str = "/etcdserverpb.Watch/Watch";
const AUTH: &str = "/etcdserverpb.Auth/Authenticate";
const KEY: &[u8] = b"\x0a\x01k";
const CREDS: &[u8] = b"\x0a\x04root\x12\x02pw";
const TOKEN: &[u8] = b"\x12\x03one";
const EMPTY: &[u8] = b"";
const LIMIT: Duration = Duration::from_secs(15);

// Tonic handles framing, trailers and HTTP/2 flow control. Keep the protobuf payloads
// visible to the fixture so a wrong field number in the client cannot round-trip unnoticed.
struct Payload;
impl tonic::codec::Codec for Payload {
    type Encode = Bytes;
    type Decode = Bytes;
    type Encoder = Self;
    type Decoder = Self;
    fn encoder(&mut self) -> Self {
        Self
    }
    fn decoder(&mut self) -> Self {
        Self
    }
}
impl Encoder for Payload {
    type Item = Bytes;
    type Error = Status;
    fn encode(&mut self, item: Bytes, dst: &mut EncodeBuf<'_>) -> Result<(), Status> {
        dst.put(item);
        Ok(())
    }
}
impl Decoder for Payload {
    type Item = Bytes;
    type Error = Status;
    fn decode(&mut self, src: &mut DecodeBuf<'_>) -> Result<Option<Bytes>, Status> {
        Ok(Some(src.copy_to_bytes(src.remaining())))
    }
}

struct Exchange {
    path: &'static str,
    request: Bytes,
    token: Option<&'static str>,
    reply: Result<Vec<Bytes>, Status>,
}
impl Exchange {
    fn unary(path: &'static str, req: &'static [u8], reply: &'static [u8]) -> Self {
        Self {
            path,
            request: req.into(),
            token: None,
            reply: Ok(vec![reply.into()]),
        }
    }
    fn error(path: &'static str, req: &'static [u8], status: Status) -> Self {
        Self {
            reply: Err(status),
            ..Self::unary(path, req, EMPTY)
        }
    }
    fn watch(req: Vec<u8>, messages: Vec<wire::WatchResponse>) -> Self {
        Self {
            path: WATCH,
            request: req.into(),
            token: None,
            reply: Ok(messages
                .into_iter()
                .map(|m| m.encode_to_vec().into())
                .collect()),
        }
    }
    fn token(mut self, token: &'static str) -> Self {
        self.token = Some(token);
        self
    }
}

#[derive(Default)]
struct Script {
    steps: VecDeque<Exchange>,
    errors: Vec<String>,
}
impl Script {
    fn router(script: Arc<Mutex<Self>>) -> Router {
        Router::new().fallback(post(move |req: Request| {
            let script = Arc::clone(&script);
            async move {
                let path = req.uri().path().to_owned();
                Grpc::new(Payload)
                    .streaming(
                        tower::service_fn(move |req: tonic::Request<Streaming<Bytes>>| {
                            let script = Arc::clone(&script);
                            let path = path.clone();
                            async move {
                                let token =
                                    req.metadata().get("token").map(|v| v.as_bytes().to_vec());
                                let request =
                                    req.into_inner().message().await?.ok_or_else(|| {
                                        Status::invalid_argument("missing request")
                                    })?;
                                let mut state = script.lock();
                                let Some(step) = state.steps.pop_front() else {
                                    state.errors.push(format!("unexpected {path}"));
                                    return Err(Status::unimplemented("unexpected RPC"));
                                };
                                if path != step.path
                                    || step.request != request
                                    || token.as_deref() != step.token.map(str::as_bytes)
                                {
                                    state.errors.push(format!(
                                        "expected {} {:?} token {:?}, got {} {:?} token {:?}",
                                        step.path, step.request, step.token, path, request, token
                                    ));
                                    return Err(Status::invalid_argument("RPC mismatch"));
                                }
                                Ok(tonic::Response::new(stream::iter(
                                    step.reply?.into_iter().map(Ok),
                                )))
                            }
                        }),
                        req,
                    )
                    .await
            }
        }))
    }
}
struct Peer {
    endpoint: String,
    script: Arc<Mutex<Script>>,
    server: tokio::task::JoinHandle<()>,
}
impl Peer {
    async fn tcp(steps: Vec<Exchange>) -> Self {
        Self::with_router(steps, |r| r).await
    }
    async fn with_router(steps: Vec<Exchange>, f: impl FnOnce(Router) -> Router) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let script = Arc::new(Mutex::new(Script {
            steps: steps.into(),
            ..Default::default()
        }));
        let router = f(Script::router(script.clone()));
        let incoming = stream::unfold(listener, |l| async {
            let s = l.accept().await.map(|p| p.0);
            Some((s, l))
        });
        let server = tokio::spawn(async move {
            Server::builder()
                .add_routes(router.into())
                .serve_with_incoming(incoming)
                .await
                .unwrap();
        });
        Self {
            endpoint,
            script,
            server,
        }
    }
    fn cfg(&self) -> EtcdConfig {
        EtcdConfig {
            endpoints: vec![self.endpoint.clone()],
            dial_timeout: GoDuration::from_secs(2),
            ..Default::default()
        }
    }
    fn auth_cfg(&self) -> EtcdConfig {
        EtcdConfig {
            username: "root".into(),
            password: "pw".into(),
            ..self.cfg()
        }
    }
    fn check(&self) {
        let s = self.script.lock();
        assert!(s.errors.is_empty(), "{:?}", s.errors);
        assert!(s.steps.is_empty(), "{} unused requests", s.steps.len());
    }
}
impl Drop for Peer {
    fn drop(&mut self) {
        self.server.abort();
    }
}

fn watch_request(key: &[u8], end: &[u8], rev: i64) -> Vec<u8> {
    wire::WatchRequest {
        create_request: Some(wire::WatchCreateRequest {
            key: key.to_vec(),
            range_end: end.to_vec(),
            start_revision: rev,
        }),
    }
    .encode_to_vec()
}
fn watch_response(header: i64, created: bool, events: Vec<wire::Event>) -> wire::WatchResponse {
    wire::WatchResponse {
        header: Some(wire::ResponseHeader { revision: header }),
        created,
        events,
        ..Default::default()
    }
}
fn event(key: &str, val: Option<&[u8]>, rev: i64) -> wire::Event {
    wire::Event {
        event_type: i32::from(val.is_none()),
        kv: Some(wire::KeyValue {
            key: key.as_bytes().to_vec(),
            value: val.unwrap_or_default().to_vec(),
            mod_revision: rev,
            version: i64::from(val.is_some()),
        }),
    }
}
async fn read_watch(kv: &EtcdKv, key: &str, count: usize) -> Vec<String> {
    let values = Arc::new(Mutex::new(Vec::new()));
    let seen = values.clone();
    timeout(
        LIMIT,
        kv.watch_key(
            key,
            ServiceContext::background(),
            Box::new(move |v| {
                let mut seen = seen.lock();
                seen.push(*v.downcast::<String>().unwrap());
                seen.len() < count
            }),
        ),
    )
    .await
    .expect("watch failed to deliver");
    Arc::try_unwrap(values).unwrap().into_inner()
}

#[tokio::test]
async fn native_kv_range_list_txn_and_delete() {
    // etcdserverpb/rpc.proto + mvccpb/kv.proto: version=3 and mod_revision=9.
    const OLD: &[u8] = b"\x12\x0a\x0a\x01k\x18\x09\x20\x03\x2a\x01v";
    let peer = Peer::tcp(vec![
        Exchange::unary(RANGE, KEY, OLD),
        Exchange::unary(RANGE, b"\x0a\x01p\x12\x01q\x40\x01", b"\x12\x03\x0a\x01p"),
        Exchange::unary(RANGE, b"\x0a\x01\0\x12\x01\0\x40\x01", EMPTY),
        Exchange::unary(RANGE, KEY, OLD),
        Exchange::unary(
            TXN,
            b"\x0a\x05\x1a\x01k\x20\x03\x12\x08\x12\x06\x0a\x01k\x12\x01u",
            b"\x10\x01",
        ),
        Exchange::unary(DELETE, KEY, EMPTY),
    ])
    .await;
    let kv = EtcdKv::new(peer.cfg(), Arc::new(StringCodec)).unwrap();
    assert_eq!(
        *kv.get("k")
            .await
            .unwrap()
            .unwrap()
            .downcast::<String>()
            .unwrap(),
        "v"
    );
    assert_eq!(kv.list("p").await.unwrap(), ["p"]);
    assert!(kv.list("").await.unwrap().is_empty());
    kv.cas(
        "k",
        Box::new(|old| {
            assert_eq!(old.unwrap().downcast_ref::<String>().unwrap(), "v");
            Ok(CasOutcome::Update(Box::new("u".to_owned())))
        }),
    )
    .await
    .unwrap();
    kv.delete("k").await.unwrap();
    peer.check();
}

#[cfg(unix)]
#[tokio::test]
async fn native_range_over_absolute_unix_socket() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("etcd.sock");
    let listener = tokio::net::UnixListener::bind(&path).unwrap();
    let script = Arc::new(Mutex::new(Script {
        steps: vec![Exchange::unary(RANGE, KEY, b"\x12\x06\x0a\x01k\x2a\x01v")].into(),
        ..Default::default()
    }));
    let router = Script::router(script.clone());
    let incoming = stream::unfold(listener, |l| async {
        let s = l.accept().await.map(|p| p.0);
        Some((s, l))
    });
    let server = tokio::spawn(async move {
        Server::builder()
            .add_routes(router.into())
            .serve_with_incoming(incoming)
            .await
            .unwrap();
    });
    let peer = Peer {
        endpoint: format!("unix://{}", path.display()),
        script,
        server,
    };
    let kv = EtcdKv::new(peer.cfg(), Arc::new(StringCodec)).unwrap();
    assert_eq!(
        *kv.get("k")
            .await
            .unwrap()
            .unwrap()
            .downcast::<String>()
            .unwrap(),
        "v"
    );
    peer.check();
}

#[tokio::test]
async fn resumed_creation_ack_does_not_skip_undelivered_revision() {
    let req = |rev| watch_request(b"k", b"", rev);
    // Store revisions 12/14 in the headers are ahead of the delivered events.
    let peer = Peer::tcp(vec![
        Exchange::watch(req(0), vec![watch_response(8, true, vec![])]),
        Exchange::watch(
            req(8),
            vec![
                watch_response(12, true, vec![]),
                watch_response(12, false, vec![event("k", Some(b"10"), 10)]),
            ],
        ),
        Exchange::watch(req(11), vec![watch_response(12, true, vec![])]),
        Exchange::watch(
            req(11),
            vec![
                watch_response(14, true, vec![]),
                watch_response(14, false, vec![event("k", Some(b"11"), 11)]),
                watch_response(14, false, vec![]),
            ],
        ),
        Exchange::watch(
            req(15),
            vec![
                watch_response(15, true, vec![]),
                watch_response(15, false, vec![event("k", Some(b"15"), 15)]),
            ],
        ),
    ])
    .await;
    let kv = EtcdKv::new(peer.cfg(), Arc::new(StringCodec)).unwrap();
    assert_eq!(read_watch(&kv, "k", 3).await, ["10", "11", "15"]);
    peer.check();
}

const REJECT: &str = "etcdserver: authentication failed, invalid user ID or password";
const OLD_REVISION: &str = "etcdserver: revision of auth store is old";
const NO_AUTH: &str = "etcdserver: authentication is not enabled";
const WATCH_K: &[u8] = b"\x0a\x03\x0a\x01k";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn credential_rejection_fails_client_construction() {
    let peer = Peer::tcp(vec![
        Exchange::error(AUTH, CREDS, Status::invalid_argument(REJECT)),
        Exchange::error(AUTH, CREDS, Status::unauthenticated(REJECT)),
    ])
    .await;
    let err = EtcdKv::new(peer.auth_cfg(), Arc::new(StringCodec))
        .err()
        .expect("sync factory published client");
    assert!(err.to_string().contains(REJECT), "{err}");
    let err = EtcdKv::connect(peer.auth_cfg(), Arc::new(StringCodec))
        .await
        .err()
        .expect("async factory published client");
    assert!(err.to_string().contains(REJECT), "{err}");
    peer.check();
}

#[tokio::test]
async fn initial_authentication_is_bounded_by_dial_timeout() {
    let stalled = Peer::with_router(vec![], |r| {
        r.route(AUTH, post(|| async { std::future::pending::<()>().await }))
    })
    .await;
    let cfg = EtcdConfig {
        dial_timeout: GoDuration::from_millis(100),
        ..stalled.auth_cfg()
    };
    let err = timeout(
        Duration::from_secs(3),
        EtcdKv::connect(cfg, Arc::new(StringCodec)),
    )
    .await
    .expect("startup auth never timed out")
    .err()
    .expect("stalled auth was accepted");
    assert!(
        err.to_string().to_ascii_lowercase().contains("deadline"),
        "{err}"
    );
}

#[tokio::test]
async fn empty_credentials_and_auth_not_enabled_use_no_token() {
    let peer = Peer::tcp(vec![
        Exchange::unary(RANGE, KEY, EMPTY),
        Exchange::unary(RANGE, KEY, EMPTY),
        Exchange::error(AUTH, CREDS, Status::failed_precondition(NO_AUTH)),
        Exchange::unary(RANGE, KEY, EMPTY),
        Exchange::error(
            RANGE,
            KEY,
            Status::invalid_argument("etcdserver: user name is empty"),
        ),
        Exchange::unary(AUTH, CREDS, TOKEN),
        Exchange::unary(RANGE, KEY, EMPTY).token("one"),
    ])
    .await;
    for (username, password) in [("root", ""), ("", "pw")] {
        let cfg = EtcdConfig {
            username: username.into(),
            password: password.into(),
            ..peer.cfg()
        };
        let kv = EtcdKv::connect(cfg, Arc::new(StringCodec)).await.unwrap();
        assert!(kv.get("k").await.unwrap().is_none());
    }
    let kv = EtcdKv::connect(peer.auth_cfg(), Arc::new(StringCodec))
        .await
        .unwrap();
    assert!(kv.get("k").await.unwrap().is_none());
    assert!(kv.get("k").await.unwrap().is_none());
    peer.check();
}

#[tokio::test]
async fn initial_authentication_fails_over_on_unavailable() {
    let unavailable = Peer::tcp(vec![Exchange::error(
        AUTH,
        CREDS,
        Status::unavailable("connection lost"),
    )])
    .await;
    let good = Peer::tcp(vec![
        Exchange::unary(AUTH, CREDS, TOKEN),
        Exchange::unary(RANGE, KEY, EMPTY).token("one"),
    ])
    .await;
    let cfg = EtcdConfig {
        endpoints: vec![unavailable.endpoint.clone(), good.endpoint.clone()],
        ..good.auth_cfg()
    };
    let kv = EtcdKv::connect(cfg, Arc::new(StringCodec)).await.unwrap();
    assert!(kv.get("k").await.unwrap().is_none());
    unavailable.check();
    good.check();
}

#[tokio::test]
async fn stale_token_refreshes_unary_and_watch_but_rejected_refresh_fails() {
    let peer = Peer::tcp(vec![
        Exchange::unary(AUTH, CREDS, TOKEN),
        Exchange::error(RANGE, KEY, Status::invalid_argument(OLD_REVISION)).token("one"),
        Exchange::unary(AUTH, CREDS, b"\x12\x03two"),
        Exchange::unary(RANGE, KEY, EMPTY).token("two"),
        Exchange::error(WATCH, WATCH_K, Status::invalid_argument(OLD_REVISION)).token("two"),
        Exchange::unary(AUTH, CREDS, b"\x12\x05three"),
        Exchange::watch(
            WATCH_K.to_vec(),
            vec![watch_response(5, false, vec![event("k", Some(b"ok"), 5)])],
        )
        .token("three"),
        Exchange::error(
            RANGE,
            KEY,
            Status::unauthenticated("etcdserver: invalid auth token"),
        )
        .token("three"),
        Exchange::error(AUTH, CREDS, Status::invalid_argument(REJECT)),
    ])
    .await;
    let kv = EtcdKv::connect(peer.auth_cfg(), Arc::new(StringCodec))
        .await
        .unwrap();
    assert!(kv.get("k").await.unwrap().is_none());
    assert_eq!(read_watch(&kv, "k", 1).await, ["ok"]);
    let err = kv.get("k").await.unwrap_err();
    assert!(err.to_string().contains(REJECT), "{err}");
    peer.check();
}

#[tokio::test]
async fn transient_watch_reauthentication_failure_reconnects() {
    let expired = || {
        Exchange::error(
            WATCH,
            WATCH_K,
            Status::unauthenticated("etcdserver: invalid auth token"),
        )
        .token("one")
    };
    let peer = Peer::tcp(vec![
        Exchange::unary(AUTH, CREDS, TOKEN),
        expired(),
        Exchange::error(AUTH, CREDS, Status::unavailable("etcdserver: no leader")),
        expired(),
        Exchange::unary(AUTH, CREDS, b"\x12\x03two"),
        Exchange::watch(
            WATCH_K.to_vec(),
            vec![watch_response(5, false, vec![event("k", Some(b"ok"), 5)])],
        )
        .token("two"),
    ])
    .await;
    let kv = EtcdKv::connect(peer.auth_cfg(), Arc::new(StringCodec))
        .await
        .unwrap();
    assert_eq!(read_watch(&kv, "k", 1).await, ["ok"]);
    peer.check();
}

#[tokio::test]
async fn w22_watch_delete_parity_for_key_and_prefix() {
    let codec = Arc::new(ProtoSnappyCodec::<Desc>::new("ringDesc"));
    let mut desc = Desc::default();
    desc.ingesters.insert("live".into(), Default::default());
    let encoded = codec.encode(&desc).unwrap();
    let peer = Peer::tcp(vec![
        Exchange::watch(
            WATCH_K.to_vec(),
            vec![watch_response(
                2,
                false,
                vec![event("k", Some(b"v"), 1), event("k", None, 2)],
            )],
        ),
        Exchange::watch(
            WATCH_K.to_vec(),
            vec![watch_response(
                2,
                false,
                vec![event("k", None, 1), event("k", Some(&encoded), 2)],
            )],
        ),
        Exchange::watch(
            watch_request(b"p/", b"p0", 0),
            vec![watch_response(
                2,
                false,
                vec![event("p/1", None, 1), event("p/2", Some(b"ok"), 2)],
            )],
        ),
    ])
    .await;
    let kv = EtcdKv::new(peer.cfg(), Arc::new(StringCodec)).unwrap();
    assert_eq!(read_watch(&kv, "k", 2).await, ["v", ""]);
    let proto = EtcdKv::new(peer.cfg(), codec).unwrap();
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    timeout(
        LIMIT,
        proto.watch_key(
            "k",
            ServiceContext::background(),
            Box::new(move |v| {
                tx.send(v.downcast::<Desc>().unwrap().ingesters.contains_key("live"))
                    .unwrap();
                false
            }),
        ),
    )
    .await
    .unwrap();
    assert!(rx.try_recv().unwrap());
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    timeout(
        LIMIT,
        kv.watch_prefix(
            "p/",
            ServiceContext::background(),
            Box::new(move |k, v| {
                tx.send((k.to_owned(), *v.downcast::<String>().unwrap()))
                    .unwrap();
                false
            }),
        ),
    )
    .await
    .unwrap();
    assert_eq!(rx.try_recv().unwrap(), ("p/2".into(), "ok".into()));
    peer.check();
}

#[tokio::test]
async fn rkw07_etcd_unary_request_times_out_on_blackholed_endpoint_and_fails_over() {
    // Withhold a Range reply indefinitely, even though the HTTP/2 handshake succeeded.
    let hits = Arc::new(AtomicUsize::new(0));
    let h = hits.clone();
    let stalled = Peer::with_router(vec![], move |r| {
        r.route(
            RANGE,
            post(move || {
                h.fetch_add(1, Ordering::Relaxed);
                async { std::future::pending::<()>().await }
            }),
        )
    })
    .await;
    let good = Peer::tcp(vec![
        Exchange::unary(RANGE, KEY, EMPTY),
        Exchange::unary(RANGE, KEY, EMPTY),
    ])
    .await;
    let cfg = EtcdConfig {
        endpoints: vec![stalled.endpoint.clone(), good.endpoint.clone()],
        dial_timeout: GoDuration::from_millis(250),
        ..Default::default()
    };
    let kv = EtcdKv::new(cfg, Arc::new(StringCodec)).unwrap();
    for _ in 0..2 {
        assert!(timeout(Duration::from_secs(5), kv.get("k"))
            .await
            .unwrap()
            .unwrap()
            .is_none());
    }
    assert_eq!(
        hits.load(Ordering::Relaxed),
        1,
        "must stick to healthy peer"
    );
    good.check();
}

#[tokio::test]
async fn w34_etcd_watch_64mib_cap_and_multi_message_drain() {
    let first = Arc::new(AtomicBool::new(true));
    // Never send the payload or end the stream. Only rejecting the advertised gRPC
    // length can get us to the second Watch; EOF is not a substitute for the cap.
    let peer = Peer::with_router(
        vec![Exchange::watch(
            WATCH_K.to_vec(),
            vec![
                watch_response(2, false, vec![event("k", Some(b"v1"), 2)]),
                watch_response(3, false, vec![event("k", Some(b"v2"), 3)]),
            ],
        )],
        move |r| {
            r.layer(axum::middleware::from_fn(
                move |req: Request, next: axum::middleware::Next| {
                    let oversized = first.swap(false, Ordering::Relaxed);
                    async move {
                        if oversized {
                            assert_eq!(req.uri().path(), WATCH);
                            let header = Bytes::from_static(b"\x00\x04\x00\x00\x01");
                            let body = Body::from_stream(
                                stream::iter([Ok::<_, Infallible>(header)])
                                    .chain(stream::pending()),
                            );
                            ([("content-type", "application/grpc")], body).into_response()
                        } else {
                            next.run(req).await
                        }
                    }
                },
            ))
        },
    )
    .await;
    let kv = EtcdKv::new(peer.cfg(), Arc::new(StringCodec)).unwrap();
    assert_eq!(read_watch(&kv, "k", 2).await, ["v1", "v2"]);
    peer.check();
}

// Regression: initial authentication shared one dial timeout across serial peer attempts,
// so a peer 0 that stalled for the whole timeout failed startup before the healthy peer 1
// was ever tried. client/v3 dials every endpoint through its balancer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn initial_authentication_fails_over_from_stalled_peer() {
    // Accepts TCP but never speaks HTTP/2.
    let silent = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let silent_endpoint = format!("http://{}", silent.local_addr().unwrap());
    let silent_server = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((sock, _)) = silent.accept().await {
            held.push(sock);
        }
    });
    // Completes the HTTP/2 handshake but never answers Authenticate.
    let auth_hits = Arc::new(AtomicUsize::new(0));
    let hits = auth_hits.clone();
    let stalled_rpc = Peer::with_router(vec![], move |r| {
        r.route(
            AUTH,
            post(move || {
                hits.fetch_add(1, Ordering::Relaxed);
                async { std::future::pending::<()>().await }
            }),
        )
    })
    .await;

    for stalled in [silent_endpoint.clone(), stalled_rpc.endpoint.clone()] {
        let good = Peer::tcp(vec![
            Exchange::unary(AUTH, CREDS, TOKEN),
            Exchange::unary(RANGE, KEY, EMPTY).token("one"),
            Exchange::unary(RANGE, KEY, EMPTY).token("one"),
        ])
        .await;
        let cfg = EtcdConfig {
            endpoints: vec![stalled.clone(), good.endpoint.clone()],
            dial_timeout: GoDuration::from_millis(300),
            ..good.auth_cfg()
        };
        let kv = timeout(
            Duration::from_secs(5),
            EtcdKv::connect(cfg, Arc::new(StringCodec)),
        )
        .await
        .expect("startup hung")
        .unwrap_or_else(|e| panic!("stalled peer {stalled} blocked failover: {e}"));
        for _ in 0..2 {
            assert!(timeout(Duration::from_secs(5), kv.get("k"))
                .await
                .unwrap()
                .unwrap()
                .is_none());
        }
        good.check();
    }
    assert_eq!(auth_hits.load(Ordering::Relaxed), 1);
    silent_server.abort();
}

fn large_range_response() -> (wire::RangeResponse, usize) {
    const SIZE: usize = 65 * 1024 * 1024;
    let resp = wire::RangeResponse {
        header: Some(wire::ResponseHeader { revision: 7 }),
        kvs: vec![wire::KeyValue {
            key: b"k".to_vec(),
            value: vec![b'x'; SIZE],
            mod_revision: 6,
            version: 1,
        }],
    };
    (resp, SIZE)
}

// Regression: a 64 MiB receive cap on unary RPCs rejected large unpaged Range responses,
// wedging prefix-watch recovery after compaction on the same revision forever. client/v3
// receives up to math.MaxInt32 bytes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn range_and_compacted_watch_recovery_accept_responses_over_64mib() {
    let (range, size) = large_range_response();
    let range = Bytes::from(range.encode_to_vec());
    assert!(range.len() > 64 * 1024 * 1024);
    let compacted = wire::WatchResponse {
        header: Some(wire::ResponseHeader { revision: 7 }),
        canceled: true,
        compact_revision: 5,
        cancel_reason: "mvcc: required revision has been compacted".into(),
        ..Default::default()
    };
    let large_range = || Exchange {
        path: RANGE,
        request: Bytes::from_static(KEY),
        token: None,
        reply: Ok(vec![range.clone()]),
    };
    let peer = Peer::tcp(vec![
        large_range(),
        Exchange::watch(WATCH_K.to_vec(), vec![compacted]),
        large_range(),
    ])
    .await;
    let kv = EtcdKv::new(peer.cfg(), Arc::new(StringCodec)).unwrap();
    let value = timeout(LIMIT, kv.get("k"))
        .await
        .expect("range hung")
        .expect("large range rejected")
        .expect("missing key");
    assert_eq!(value.downcast::<String>().unwrap().len(), size);
    let recovered = read_watch(&kv, "k", 1).await;
    assert_eq!(recovered.len(), 1);
    assert_eq!(recovered[0].len(), size);
    peer.check();
}

/// Exponential backoff short enough that retry loops finish within a test.
const FAST: BackoffConfig = BackoffConfig {
    min_backoff: Duration::from_millis(10),
    max_backoff: Duration::from_millis(40),
    max_retries: 0,
};

fn native(kv: &mut EtcdKv) -> &mut Rpc {
    match &mut kv.backend {
        Backend::Native(rpc) => rpc,
        Backend::Mock(_) => unreachable!(),
    }
}

fn range_request() -> wire::RangeRequest {
    wire::RangeRequest {
        key: b"k".to_vec(),
        ..Default::default()
    }
}

#[derive(Clone, Copy)]
enum Abort {
    /// Close the connection without sending response headers, trailers or GOAWAY.
    Close,
    /// Answer with RST_STREAM(CANCEL) before any headers and keep the connection usable.
    Reset,
}

/// Completes the HTTP/2 handshake on its first `aborted_connections` connections and aborts
/// every request it receives there, after recording its path. Later connections are served
/// by a scripted peer.
struct Flaky {
    endpoint: String,
    connections: Arc<AtomicUsize>,
    aborted: Arc<Mutex<Vec<String>>>,
    script: Arc<Mutex<Script>>,
    tasks: [tokio::task::JoinHandle<()>; 2],
}
impl Flaky {
    async fn new(aborted_connections: usize, abort: Abort, steps: Vec<Exchange>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let script = Arc::new(Mutex::new(Script {
            steps: steps.into(),
            ..Default::default()
        }));
        let router = Script::router(script.clone());
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let server = tokio::spawn(async move {
            Server::builder()
                .add_routes(router.into())
                .serve_with_incoming(UnboundedReceiverStream::new(rx).map(Ok::<_, std::io::Error>))
                .await
                .unwrap();
        });
        let connections = Arc::new(AtomicUsize::new(0));
        let aborted = Arc::new(Mutex::new(Vec::new()));
        let (count, seen) = (connections.clone(), aborted.clone());
        let acceptor = tokio::spawn(async move {
            while let Ok((sock, _)) = listener.accept().await {
                if count.fetch_add(1, Ordering::SeqCst) >= aborted_connections {
                    let _ = tx.send(sock);
                    continue;
                }
                let seen = seen.clone();
                tokio::spawn(async move {
                    let Ok(mut conn) = h2::server::handshake(sock).await else {
                        return;
                    };
                    while let Some(Ok((req, mut respond))) = conn.accept().await {
                        seen.lock().push(req.uri().path().to_owned());
                        match abort {
                            Abort::Close => return,
                            Abort::Reset => respond.send_reset(h2::Reason::CANCEL),
                        }
                    }
                });
            }
        });
        Self {
            endpoint,
            connections,
            aborted,
            script,
            tasks: [acceptor, server],
        }
    }
    fn aborted(&self) -> Vec<String> {
        self.aborted.lock().clone()
    }
    fn check(&self) {
        let s = self.script.lock();
        assert!(s.errors.is_empty(), "{:?}", s.errors);
        assert!(s.steps.is_empty(), "{} unused requests", s.steps.len());
    }
}
impl Drop for Flaky {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

fn cfg(endpoints: &[&str], dial_ms: i64) -> EtcdConfig {
    EtcdConfig {
        endpoints: endpoints.iter().map(|e| (*e).to_owned()).collect(),
        dial_timeout: GoDuration::from_millis(dial_ms),
        ..Default::default()
    }
}

fn auth(cfg: EtcdConfig) -> EtcdConfig {
    EtcdConfig {
        username: "root".into(),
        password: "pw".into(),
        ..cfg
    }
}

#[tokio::test]
async fn stale_channel_invalidation_keeps_replacement() {
    let peer = Peer::tcp(vec![]).await;
    let rpc = Rpc::new(&peer.cfg()).unwrap();
    let transport = &rpc.peers[0];
    let (a, _) = transport.channel().await.unwrap();
    assert_eq!(transport.channel().await.unwrap().0, a, "cached channel");
    transport.invalidate_channel(a);
    let (b, _) = transport.channel().await.unwrap();
    assert_ne!(a, b);
    // A late failure reported against channel a must not evict channel b.
    transport.invalidate_channel(a);
    assert_eq!(transport.channel().await.unwrap().0, b);
    transport.invalidate_channel(b);
    assert_ne!(transport.channel().await.unwrap().0, b);
}

#[tokio::test]
async fn range_returns_wire_status_without_retry() {
    for code in [Code::Unavailable, Code::Unknown, Code::Cancelled] {
        let peer = Peer::tcp(vec![Exchange::error(
            RANGE,
            KEY,
            Status::new(code, "etcdserver: from the wire"),
        )])
        .await;
        let rpc = Rpc::new(&peer.cfg()).unwrap();
        let err = timeout(
            Duration::from_secs(2),
            rpc.raw_unary::<_, wire::RangeResponse>(RANGE, &range_request(), &None),
        )
        .await
        .unwrap_or_else(|_| panic!("{code:?} from etcd was retried"))
        .expect_err("error status accepted");
        assert_eq!(err.code(), code);
        assert_eq!(err.message(), "etcdserver: from the wire");
        // Exactly one Range: a repeat would be recorded as an unexpected RPC.
        peer.check();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn authentication_fails_over_when_connection_drops_after_dispatch() {
    let flaky = Flaky::new(usize::MAX, Abort::Close, vec![]).await;
    let good = Peer::tcp(vec![
        Exchange::unary(AUTH, CREDS, TOKEN),
        Exchange::unary(RANGE, KEY, EMPTY).token("one"),
    ])
    .await;
    let kv = timeout(
        Duration::from_secs(5),
        EtcdKv::connect(
            auth(cfg(&[&flaky.endpoint, &good.endpoint], 300)),
            Arc::new(StringCodec),
        ),
    )
    .await
    .expect("startup hung")
    .expect("startup failed instead of failing over");
    assert!(kv.get("k").await.unwrap().is_none());
    assert_eq!(flaky.aborted(), [AUTH]);
    good.check();

    let only = Flaky::new(usize::MAX, Abort::Close, vec![]).await;
    let err = timeout(
        Duration::from_secs(5),
        EtcdKv::connect(auth(cfg(&[&only.endpoint], 300)), Arc::new(StringCodec)),
    )
    .await
    .expect("startup hung")
    .err()
    .expect("authenticated against a dropping peer");
    assert!(err.to_string().contains("DeadlineExceeded"), "{err}");
    let aborted = only.aborted();
    assert!(aborted.len() >= 2, "Authenticate was not retried: {aborted:?}");
    assert!(aborted.iter().all(|p| p == AUTH), "{aborted:?}");
}

#[tokio::test]
async fn dispatched_range_transport_retries_are_bounded() {
    let flaky = Flaky::new(usize::MAX, Abort::Close, vec![]).await;
    let mut rpc = Rpc::new(&cfg(&[&flaky.endpoint], 500)).unwrap();
    rpc.max_dispatched = 3;
    rpc.reconnect_backoff = FAST;
    let err = timeout(
        Duration::from_secs(10),
        rpc.raw_unary::<_, wire::RangeResponse>(RANGE, &range_request(), &None),
    )
    .await
    .expect("Range retried without bound")
    .expect_err("dropped Range succeeded");
    assert!(
        std::error::Error::source(&*err).is_some(),
        "expected the last transport error, got {err}"
    );
    assert_eq!(flaky.aborted(), [RANGE; 3]);
    assert_eq!(flaky.connections.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn mutation_lost_after_dispatch_is_not_replayed() {
    let flaky = Flaky::new(usize::MAX, Abort::Close, vec![]).await;
    let fallback = Peer::tcp(vec![]).await;
    let kv = EtcdKv::new(
        cfg(&[&flaky.endpoint, &fallback.endpoint], 500),
        Arc::new(StringCodec),
    )
    .unwrap();
    timeout(Duration::from_secs(5), kv.delete("k"))
        .await
        .expect("delete hung")
        .expect_err("lost Delete reported success");
    timeout(Duration::from_secs(5), kv.compare_put("k", 0, b"v".to_vec()))
        .await
        .expect("txn hung")
        .expect_err("lost Txn reported success");
    assert_eq!(flaky.aborted(), [DELETE, TXN]);
    // The fallback peer saw no request at all.
    fallback.check();
}

#[tokio::test]
async fn range_retries_after_connection_drops_with_request_in_flight() {
    const VALUE: &[u8] = b"\x12\x06\x0a\x01k\x2a\x01v";
    let flaky = Flaky::new(1, Abort::Close, vec![Exchange::unary(RANGE, KEY, VALUE)]).await;
    let mut kv = EtcdKv::new(cfg(&[&flaky.endpoint], 500), Arc::new(StringCodec)).unwrap();
    native(&mut kv).reconnect_backoff = FAST;
    let value = timeout(LIMIT, kv.get("k"))
        .await
        .expect("range hung")
        .expect("range failed instead of retrying")
        .expect("missing key");
    assert_eq!(*value.downcast::<String>().unwrap(), "v");
    // Attempt 1 reached the aborting connection, attempt 2 a fresh one.
    assert_eq!(flaky.aborted(), [RANGE]);
    assert_eq!(flaky.connections.load(Ordering::SeqCst), 2);
    flaky.check();

    let flaky = Flaky::new(usize::MAX, Abort::Close, vec![]).await;
    let good = Peer::tcp(vec![Exchange::unary(RANGE, KEY, EMPTY)]).await;
    let kv = EtcdKv::new(
        cfg(&[&flaky.endpoint, &good.endpoint], 500),
        Arc::new(StringCodec),
    )
    .unwrap();
    assert!(timeout(LIMIT, kv.get("k"))
        .await
        .expect("failover hung")
        .expect("failover failed")
        .is_none());
    assert_eq!(flaky.aborted(), [RANGE]);
    good.check();
}

#[tokio::test]
async fn watch_reset_before_headers_reconnects_on_fresh_channel() {
    let flaky = Flaky::new(
        1,
        Abort::Reset,
        vec![Exchange::watch(
            WATCH_K.to_vec(),
            vec![watch_response(5, false, vec![event("k", Some(b"ok"), 5)])],
        )],
    )
    .await;
    let kv = EtcdKv::new(cfg(&[&flaky.endpoint], 500), Arc::new(StringCodec)).unwrap();
    assert_eq!(read_watch(&kv, "k", 1).await, ["ok"]);
    // The reset connection stays usable; only discarding the channel reaches connection 2.
    assert_eq!(flaky.aborted(), [WATCH]);
    assert!(flaky.connections.load(Ordering::SeqCst) >= 2);
    flaky.check();
}

/// Caches a channel whose tower buffer worker is gone, so `ready()` fails on it locally.
fn poison_cached_channel(rpc: &mut Rpc, idx: usize) {
    rpc.peers[idx].clear_channel();
    let rpc = &*rpc;
    std::thread::scope(|s| {
        s.spawn(|| {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(rpc.peers[idx].channel()).unwrap();
        })
        .join()
        .unwrap();
    });
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn readiness_failure_on_cached_channel_reconnects() {
    const VALUE: &[u8] = b"\x12\x06\x0a\x01k\x2a\x01v";
    let peer = Peer::tcp(vec![
        Exchange::unary(RANGE, KEY, VALUE),
        Exchange::watch(
            WATCH_K.to_vec(),
            vec![watch_response(5, false, vec![event("k", Some(b"ok"), 5)])],
        ),
    ])
    .await;
    let mut kv = EtcdKv::new(peer.cfg(), Arc::new(StringCodec)).unwrap();
    native(&mut kv).reconnect_backoff = FAST;

    poison_cached_channel(native(&mut kv), 0);
    let value = timeout(LIMIT, kv.get("k"))
        .await
        .expect("range hung")
        .expect("readiness failure returned as an etcd response")
        .expect("missing key");
    assert_eq!(*value.downcast::<String>().unwrap(), "v");

    poison_cached_channel(native(&mut kv), 0);
    assert_eq!(read_watch(&kv, "k", 1).await, ["ok"]);
    peer.check();
}

#[tokio::test]
async fn dispatched_authentication_retries_are_bounded_before_the_deadline() {
    let flaky = Flaky::new(usize::MAX, Abort::Close, vec![]).await;
    let mut rpc = Rpc::new(&auth(cfg(&[&flaky.endpoint], 5000))).unwrap();
    rpc.max_dispatched = 3;
    let start = tokio::time::Instant::now();
    let err = timeout(Duration::from_secs(3), rpc.authenticate(&None))
        .await
        .expect("Authenticate retried until the dial deadline")
        .expect_err("dropped Authenticate succeeded");
    assert!(start.elapsed() < Duration::from_secs(3));
    assert_ne!(err.code(), Code::DeadlineExceeded, "{err}");
    assert!(
        std::error::Error::source(&*err).is_some(),
        "expected the last transport error, got {err}"
    );
    assert_eq!(flaky.aborted(), [AUTH; 3]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn range_wire_unavailable_at_dispatch_cap_is_not_sent_to_next_peer() {
    // Peer 0 loses dispatch 1, peer 1 cannot be dispatched to in that sweep, and peer 0
    // answers dispatch 2 with a wire Unavailable. Peer 1 would receive dispatch 3.
    let flaky = Flaky::new(
        1,
        Abort::Close,
        vec![Exchange::error(
            RANGE,
            KEY,
            Status::unavailable("etcdserver: no leader"),
        )],
    )
    .await;
    let next = Peer::tcp(vec![]).await;
    let mut rpc = Rpc::new(&cfg(&[&flaky.endpoint, &next.endpoint], 500)).unwrap();
    rpc.max_dispatched = 2;
    rpc.reconnect_backoff = FAST;
    poison_cached_channel(&mut rpc, 1);
    let err = timeout(
        LIMIT,
        rpc.raw_unary::<_, wire::RangeResponse>(RANGE, &range_request(), &None),
    )
    .await
    .expect("range hung")
    .expect_err("Range succeeded");
    assert_eq!(err.code(), Code::Unavailable);
    assert_eq!(err.message(), "etcdserver: no leader");
    assert_eq!(flaky.aborted(), [RANGE]);
    flaky.check();
    next.check();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn authentication_ready_timeout_invalidates_channel_and_retries() {
    use tower::{Service, ServiceExt};
    let peer = Peer::tcp(vec![Exchange::unary(AUTH, CREDS, TOKEN)]).await;
    let refused = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let refused_endpoint = format!("http://{}", refused.local_addr().unwrap());
    drop(refused);
    let rpc = Rpc::new(&auth(cfg(&[&peer.endpoint, &refused_endpoint], 300))).unwrap();

    // A one-slot buffer whose only message waits forever for a connection: ready() never resolves.
    let stuck = tonic::transport::Endpoint::from_static("http://127.0.0.1:1")
        .buffer_size(1)
        .connect_with_connector_lazy(tower::service_fn(|_: tonic::transport::Uri| {
            std::future::pending::<
                Result<hyper_util::rt::TokioIo<tokio::net::TcpStream>, std::io::Error>,
            >()
        }));
    let mut holder = stuck.clone();
    holder.ready().await.unwrap();
    let _queued = holder.call(tonic::codegen::http::Request::new(tonic::body::empty_body()));
    let hung = rpc.peers[0].install_channel(stuck);

    timeout(Duration::from_secs(5), rpc.authenticate(&None))
        .await
        .expect("authenticate hung")
        .expect("ready() timeout was returned as an etcd response");
    assert_eq!(rpc.token().await.unwrap().to_str().unwrap(), "one");
    assert_ne!(rpc.peers[0].channel().await.unwrap().0, hung);
    peer.check();
}
