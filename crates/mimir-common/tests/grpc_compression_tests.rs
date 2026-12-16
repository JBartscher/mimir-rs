//! Ported from google.golang.org/grpc/rpc_util.go (compress, recvAndDecompress, checkRecvPayload),
//! google.golang.org/grpc/stream.go (send limits, unregistered compressors),
//! github.com/grafana/dskit/grpcencoding/snappy/snappy.go and
//! github.com/grafana/mimir/pkg/util/grpcencoding/s2/s2.go: client and server message
//! compression and size limits as seen by grpc-go peers.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use bytes::Bytes;
use mimir_common::grpc_compression::{GrpcCompressionChannel, GrpcCompressionEchoService};
use mimir_proto::httpgrpcpb::http_client::HttpClient;
use mimir_proto::httpgrpcpb::http_server::{Http, HttpServer};
use mimir_proto::httpgrpcpb::{HttpRequest, HttpResponse};
use parking_lot::Mutex;
use tonic::Code;

const MIB: usize = 1 << 20;

fn random_bytes(n: usize) -> Bytes {
    let mut x: u64 = 0x9E37_79B9_7F4A_7C15;
    (0..n)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x as u8
        })
        .collect::<Vec<u8>>()
        .into()
}

fn compressible_bytes(n: usize) -> Bytes {
    b"series{tenant=\"tenant-a\",job=\"mimir-tsdb\"} "
        .iter()
        .copied()
        .cycle()
        .take(n)
        .collect::<Vec<u8>>()
        .into()
}

struct Echo;

#[tonic::async_trait]
impl Http for Echo {
    async fn handle(
        &self,
        request: tonic::Request<HttpRequest>,
    ) -> Result<tonic::Response<HttpResponse>, tonic::Status> {
        let req = request.into_inner();
        let body = if let Some(n) = req.url.strip_prefix("/random/") {
            random_bytes(n.parse().unwrap())
        } else if let Some(n) = req.url.strip_prefix("/zeros/") {
            vec![0u8; n.parse().unwrap()].into()
        } else {
            req.body
        };
        Ok(tonic::Response::new(HttpResponse {
            code: 200,
            headers: Vec::new(),
            body,
        }))
    }
}

type Seen = Arc<Mutex<Vec<Option<String>>>>;

fn encoding_of(headers: &http::HeaderMap) -> Option<String> {
    headers
        .get("grpc-encoding")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string)
}

#[derive(Clone)]
struct RecordRequestEncoding<S> {
    inner: S,
    seen: Seen,
}

impl<S: tonic::server::NamedService> tonic::server::NamedService for RecordRequestEncoding<S> {
    const NAME: &'static str = S::NAME;
}

impl<S> tower::Service<http::Request<tonic::body::BoxBody>> for RecordRequestEncoding<S>
where
    S: tower::Service<http::Request<tonic::body::BoxBody>>,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = S::Future;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, req: http::Request<tonic::body::BoxBody>) -> Self::Future {
        self.seen.lock().push(encoding_of(req.headers()));
        self.inner.call(req)
    }
}

/// Client transport recording the response `grpc-encoding` and optionally forcing a request one.
#[derive(Clone)]
struct WireChannel {
    inner: tonic::transport::Channel,
    seen: Seen,
    force_encoding: Option<&'static str>,
}

impl tower::Service<http::Request<tonic::body::BoxBody>> for WireChannel {
    type Response = http::Response<tonic::body::BoxBody>;
    type Error = tonic::transport::Error;
    type Future =
        Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send + 'static>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        tower::Service::poll_ready(&mut self.inner, cx)
    }

    fn call(&mut self, mut req: http::Request<tonic::body::BoxBody>) -> Self::Future {
        if let Some(enc) = self.force_encoding {
            req.headers_mut()
                .insert("grpc-encoding", http::HeaderValue::from_static(enc));
        }
        let fut = tower::Service::call(&mut self.inner, req);
        let seen = Arc::clone(&self.seen);
        Box::pin(async move {
            let resp = fut.await?;
            seen.lock().push(encoding_of(resp.headers()));
            Ok(resp)
        })
    }
}

struct Peer {
    url: String,
    server_seen: Seen,
}

async fn serve(max_recv: usize, max_send: usize) -> Peer {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server_seen = Seen::default();
    let svc = RecordRequestEncoding {
        inner: GrpcCompressionEchoService::new_with_limits(
            HttpServer::new(Echo)
                .max_decoding_message_size(usize::MAX)
                .max_encoding_message_size(usize::MAX),
            max_recv,
            max_send,
        ),
        seen: Arc::clone(&server_seen),
    };
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(svc)
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
    );
    Peer {
        url: format!("http://{addr}"),
        server_seen,
    }
}

fn wire(peer: &Peer, force_encoding: Option<&'static str>) -> (WireChannel, Seen) {
    let seen = Seen::default();
    let inner = tonic::transport::Endpoint::from_shared(peer.url.clone())
        .unwrap()
        .connect_lazy();
    (
        WireChannel {
            inner,
            seen: Arc::clone(&seen),
            force_encoding,
        },
        seen,
    )
}

fn client(
    channel: WireChannel,
    compression: &str,
    max_recv: usize,
    max_send: usize,
) -> HttpClient<GrpcCompressionChannel<WireChannel>> {
    HttpClient::new(GrpcCompressionChannel::new(
        channel,
        compression,
        max_recv,
        max_send,
    ))
    .max_decoding_message_size(usize::MAX)
    .max_encoding_message_size(usize::MAX)
}

fn request(url: &str, body: Bytes) -> HttpRequest {
    HttpRequest {
        method: "POST".to_string(),
        url: url.to_string(),
        headers: Vec::new(),
        body,
    }
}

#[tokio::test]
async fn every_go_registered_compressor_round_trips_messages_above_4_mib() {
    let peer = serve(400 * MIB, 400 * MIB).await;
    for compression in ["", "gzip", "snappy", "s2"] {
        for body in [compressible_bytes(6 * MIB), random_bytes(6 * MIB)] {
            let (channel, client_seen) = wire(&peer, None);
            let mut c = client(channel, compression, 400 * MIB, 400 * MIB);
            peer.server_seen.lock().clear();
            let resp = c
                .handle(request("/echo", body.clone()))
                .await
                .unwrap_or_else(|e| panic!("{compression:?}: {e:?}"))
                .into_inner();
            assert_eq!(resp.body, body, "{compression:?}");
            let want = (!compression.is_empty()).then(|| compression.to_string());
            assert_eq!(
                *peer.server_seen.lock(),
                vec![want.clone()],
                "request {compression:?}"
            );
            assert_eq!(*client_seen.lock(), vec![want], "response {compression:?}");
        }
    }
}

#[tokio::test]
async fn client_send_limit_applies_to_the_compressed_message() {
    let peer = serve(400 * MIB, 400 * MIB).await;
    for compression in ["", "gzip", "snappy", "s2"] {
        let (channel, _) = wire(&peer, None);
        let mut c = client(channel, compression, 400 * MIB, MIB);
        peer.server_seen.lock().clear();
        let err = c
            .handle(request("/echo", random_bytes(2 * MIB)))
            .await
            .expect_err("incompressible message above max send");
        assert_eq!(
            err.code(),
            Code::ResourceExhausted,
            "{compression:?}: {err:?}"
        );
        assert!(
            err.message()
                .starts_with("trying to send message larger than max (")
                && err.message().ends_with(" vs. 1048576)"),
            "{compression:?}: {}",
            err.message()
        );
        if !compression.is_empty() {
            let (channel, _) = wire(&peer, None);
            let mut c = client(channel, compression, 400 * MIB, MIB);
            c.handle(request("/echo", compressible_bytes(2 * MIB)))
                .await
                .unwrap_or_else(|e| panic!("{compression:?}: compressed below max send: {e:?}"));
        }
    }
}

#[tokio::test]
async fn client_recv_limits_match_grpc_go() {
    let peer = serve(400 * MIB, 400 * MIB).await;
    for compression in ["", "gzip", "snappy", "s2"] {
        let (channel, _) = wire(&peer, None);
        let mut c = client(channel, compression, MIB, 400 * MIB);
        let err = c
            .handle(request(&format!("/random/{}", 2 * MIB), Bytes::new()))
            .await
            .expect_err("response above max recv");
        assert_eq!(
            err.code(),
            Code::ResourceExhausted,
            "{compression:?}: {err:?}"
        );
        assert!(
            err.message()
                .starts_with("grpc: received message larger than max (")
                && err.message().ends_with(" vs. 1048576)"),
            "{compression:?}: {}",
            err.message()
        );
        if compression.is_empty() {
            continue;
        }
        let (channel, _) = wire(&peer, None);
        let mut c = client(channel, compression, MIB, 400 * MIB);
        let err = c
            .handle(request(&format!("/zeros/{}", 2 * MIB), Bytes::new()))
            .await
            .expect_err("decompressed response above max recv");
        assert_eq!(
            err.code(),
            Code::ResourceExhausted,
            "{compression:?}: {err:?}"
        );
        assert_eq!(
            err.message(),
            "grpc: received message after decompression larger than max 1048576",
            "{compression:?}"
        );
    }
}

#[tokio::test]
async fn server_recv_limits_match_grpc_go() {
    let peer = serve(MIB, 400 * MIB).await;
    for compression in ["", "gzip", "snappy", "s2"] {
        let (channel, _) = wire(&peer, None);
        let mut c = client(channel, compression, 400 * MIB, 400 * MIB);
        let err = c
            .handle(request("/echo", random_bytes(2 * MIB)))
            .await
            .expect_err("request above server max recv");
        assert_eq!(
            err.code(),
            Code::ResourceExhausted,
            "{compression:?}: {err:?}"
        );
        assert!(
            err.message()
                .starts_with("grpc: received message larger than max (")
                && err.message().ends_with(" vs. 1048576)"),
            "{compression:?}: {}",
            err.message()
        );
        if compression.is_empty() {
            continue;
        }
        let (channel, _) = wire(&peer, None);
        let mut c = client(channel, compression, 400 * MIB, 400 * MIB);
        let err = c
            .handle(request("/echo", vec![0u8; 2 * MIB].into()))
            .await
            .expect_err("decompressed request above server max recv");
        assert_eq!(
            err.code(),
            Code::ResourceExhausted,
            "{compression:?}: {err:?}"
        );
        assert_eq!(
            err.message(),
            "grpc: received message after decompression larger than max 1048576",
            "{compression:?}"
        );
    }
}

#[tokio::test]
async fn server_send_limit_applies_to_the_compressed_response() {
    let peer = serve(400 * MIB, MIB).await;
    for compression in ["", "gzip", "snappy", "s2"] {
        let (channel, _) = wire(&peer, None);
        let mut c = client(channel, compression, 400 * MIB, 400 * MIB);
        let err = c
            .handle(request(&format!("/random/{}", 2 * MIB), Bytes::new()))
            .await
            .expect_err("response above server max send");
        assert_eq!(
            err.code(),
            Code::ResourceExhausted,
            "{compression:?}: {err:?}"
        );
        assert!(
            err.message()
                .starts_with("trying to send message larger than max (")
                && err.message().ends_with(" vs. 1048576)"),
            "{compression:?}: {}",
            err.message()
        );
        if !compression.is_empty() {
            let (channel, _) = wire(&peer, None);
            let mut c = client(channel, compression, 400 * MIB, 400 * MIB);
            c.handle(request(&format!("/zeros/{}", 2 * MIB), Bytes::new()))
                .await
                .unwrap_or_else(|e| panic!("{compression:?}: compressed below max send: {e:?}"));
        }
    }
}

#[tokio::test]
async fn unregistered_client_compressor_fails_the_call_like_grpc_go() {
    let peer = serve(400 * MIB, 400 * MIB).await;
    let (channel, _) = wire(&peer, None);
    let mut c = client(channel, "zstd", 400 * MIB, 400 * MIB);
    let err = c
        .handle(request("/echo", Bytes::from_static(b"x")))
        .await
        .expect_err("zstd is not registered in Go Mimir");
    assert_eq!(err.code(), Code::Internal);
    assert_eq!(
        err.message(),
        "grpc: Compressor is not installed for requested grpc-encoding \"zstd\""
    );
    assert!(peer.server_seen.lock().is_empty());
}

#[tokio::test]
async fn server_rejects_unregistered_request_compressor_like_grpc_go() {
    let peer = serve(400 * MIB, 400 * MIB).await;
    let (channel, _) = wire(&peer, Some("lz4"));
    let mut c = HttpClient::new(channel);
    let err = c
        .handle(request("/echo", Bytes::from_static(b"x")))
        .await
        .expect_err("lz4 is not registered");
    assert_eq!(err.code(), Code::Unimplemented);
    assert_eq!(
        err.message(),
        "grpc: Decompressor is not installed for grpc-encoding \"lz4\""
    );
}

#[tokio::test]
async fn server_rejects_compressors_go_mimir_does_not_register() {
    use tower::ServiceExt;
    for (enc, content_type) in [
        ("zstd", "application/grpc"),
        ("GZIP", "application/grpc+proto"),
        ("Snappy", "application/grpc"),
    ] {
        let svc = GrpcCompressionEchoService::new_with_limits(HttpServer::new(Echo), MIB, MIB);
        let req = http::Request::builder()
            .method("POST")
            .uri("/httpgrpc.HTTP/Handle")
            .header("content-type", content_type)
            .header("grpc-encoding", enc)
            .body(tonic::body::empty_body())
            .unwrap();
        let resp = svc.oneshot(req).await.unwrap();
        let h = resp.headers();
        assert_eq!(resp.status(), http::StatusCode::OK);
        assert_eq!(h.get("content-type").unwrap(), content_type, "{enc}");
        assert_eq!(h.get("grpc-status").unwrap(), "12", "{enc}");
        assert_eq!(
            h.get("grpc-message").unwrap().as_bytes(),
            format!("grpc: Decompressor is not installed for grpc-encoding \"{enc}\"").as_bytes()
        );
        assert!(h.get("grpc-accept-encoding").is_none());
        assert!(h.get("grpc-encoding").is_none());
    }
}

#[tokio::test]
async fn empty_messages_are_sent_uncompressed_like_grpc_go() {
    let peer = serve(400 * MIB, 400 * MIB).await;
    for compression in ["gzip", "snappy", "s2"] {
        let (channel, _) = wire(&peer, None);
        let mut c = client(channel, compression, 400 * MIB, 400 * MIB);
        let resp = c
            .handle(HttpRequest::default())
            .await
            .unwrap_or_else(|e| panic!("{compression:?}: {e:?}"))
            .into_inner();
        assert_eq!(resp.code, 200);
        assert!(resp.body.is_empty());
    }
}
