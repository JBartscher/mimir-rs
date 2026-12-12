//! Native RPCs used by dskit/kv/etcd (client/v3/{kv,auth,watch,retry_interceptor}.go).
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use futures::{stream, StreamExt};
use mimir_common::backoff::{Backoff, BackoffConfig};
use mimir_config::ingester::EtcdConfig;
use prost::Message;
use tokio::sync::RwLock;
use tonic::codegen::http::uri::PathAndQuery;
use tonic::{
    client::Grpc, codec::ProstCodec, metadata::AsciiMetadataValue, transport::Channel, Code,
    Request, Status, Streaming,
};

use super::{transport::Peer, wire::*, KvError};

pub(super) const RANGE: &str = "/etcdserverpb.KV/Range";
pub(super) const DELETE: &str = "/etcdserverpb.KV/DeleteRange";
pub(super) const TXN: &str = "/etcdserverpb.KV/Txn";
const AUTH: &str = "/etcdserverpb.Auth/Authenticate";
const WATCH: &str = "/etcdserverpb.Watch/Watch";

type Token = Option<AsciiMetadataValue>;

fn request<T>(body: T, token: &Token) -> Request<T> {
    let mut req = Request::new(body);
    if let Some(value) = token {
        req.metadata_mut().insert("token", value.clone());
    }
    req
}

/// client/v3 `defaultMaxCallRecvMsgSize` (`math.MaxInt32`): an unpaged prefix Range, such as
/// the snapshot recovered after a watch compaction, must never be capped below what etcd sends.
const UNARY_MAX_RECV: usize = i32::MAX as usize;
const WATCH_MAX_RECV: usize = 64 * 1024 * 1024;

fn grpc(channel: Channel, max_recv: usize) -> Grpc<Channel> {
    Grpc::new(channel)
        .max_encoding_message_size(2 * 1024 * 1024)
        .max_decoding_message_size(max_recv)
}

/// True when tonic failed locally at the transport/TLS/HTTP2 layer before receiving a gRPC
/// status from etcd (for example a TLS 1.3 post-handshake `certificate_required` alert).
fn is_transport_error(s: &Status) -> bool {
    std::error::Error::source(s).is_some()
        && matches!(s.code(), Code::Unknown | Code::Cancelled | Code::Unavailable)
}

pub(super) fn stale_token(s: &Status) -> bool {
    s.code() == Code::Unauthenticated
        || (s.code() == Code::InvalidArgument
            && matches!(
                s.message(),
                "etcdserver: revision of auth store is old" | "etcdserver: user name is empty"
            ))
}

pub(super) struct Rpc {
    pub peers: Vec<Peer>,
    pub current: AtomicUsize,
    dial: Duration,
    username: String,
    password: String,
    token: RwLock<Token>,
}

impl Rpc {
    pub fn new(cfg: &EtcdConfig) -> Result<Self, KvError> {
        Ok(Self {
            peers: Peer::from_config(cfg)?,
            current: AtomicUsize::new(0),
            dial: cfg.dial_timeout.as_std().unwrap_or_default(),
            username: cfg.username.clone(),
            password: cfg.password.clone(),
            token: RwLock::new(None),
        })
    }

    pub fn has_credentials(&self) -> bool {
        !self.username.is_empty() && !self.password.is_empty()
    }

    fn request_timeout(&self) -> Duration {
        if self.dial.is_zero() {
            Duration::from_secs(30)
        } else {
            self.dial.saturating_mul(2)
        }
    }

    pub async fn token(&self) -> Token {
        self.token.read().await.clone()
    }

    pub async fn authenticate(&self, previous: &Token) -> Result<(), Box<Status>> {
        let mut token = self.token.write().await;
        if !self.has_credentials() || token.as_ref() != previous.as_ref() {
            return Ok(());
        }
        let req = AuthenticateRequest {
            name: self.username.clone(),
            password: self.password.clone(),
        };
        let result = if self.dial.is_zero() {
            self.raw_unary::<_, AuthenticateResponse>(AUTH, &req, &None)
                .await
        } else {
            self.authenticate_with_failover(&req).await
        };
        *token = match result {
            Ok(resp) if !resp.token.is_empty() => {
                let mut value: AsciiMetadataValue = resp
                    .token
                    .parse()
                    .map_err(|_| Status::unauthenticated("invalid etcd token metadata"))?;
                value.set_sensitive(true);
                Some(value)
            }
            Ok(_) => return Err(Status::unauthenticated("empty etcd auth token").into()),
            Err(e)
                if e.code() == Code::FailedPrecondition
                    && e.message() == "etcdserver: authentication is not enabled" =>
            {
                None
            }
            Err(e) => return Err(e),
        };
        Ok(())
    }

    /// client/v3 `getToken` runs under a DialTimeout context, but the balancer dials every
    /// endpoint and picks a ready one. Give each peer its own dial budget, so a peer that stalls
    /// for the whole timeout cannot starve the healthy peers behind it.
    async fn authenticate_with_failover(
        &self,
        req: &AuthenticateRequest,
    ) -> Result<AuthenticateResponse, Box<Status>> {
        let deadline_exceeded =
            || Box::new(Status::deadline_exceeded("etcd authenticate: context deadline exceeded"));
        let deadline = tokio::time::Instant::now()
            + self
                .dial
                .saturating_mul(u32::try_from(self.peers.len()).unwrap_or(u32::MAX));
        loop {
            let first = self.current.load(Ordering::Relaxed);
            let mut response_error = None;
            for offset in 0..self.peers.len() {
                let now = tokio::time::Instant::now();
                if now >= deadline {
                    return Err(response_error.map_or_else(deadline_exceeded, Box::new));
                }
                let idx = (first + offset) % self.peers.len();
                let peer = &self.peers[idx];
                let attempt = async {
                    let chan = peer
                        .channel()
                        .await
                        .map_err(|e| (false, Status::unavailable(e.to_string())))?;
                    let mut client = grpc(chan, UNARY_MAX_RECV);
                    client
                        .ready()
                        .await
                        .map_err(|e| (false, Status::unavailable(e.to_string())))?;
                    client
                        .unary(
                            request(req.clone(), &None),
                            PathAndQuery::from_static(AUTH),
                            ProstCodec::default(),
                        )
                        .await
                        .map(tonic::Response::into_inner)
                        .map_err(|e| (true, e))
                };
                match tokio::time::timeout_at((now + self.dial).min(deadline), attempt).await {
                    Ok(Ok(resp)) => {
                        self.current.store(idx, Ordering::Relaxed);
                        return Ok(resp);
                    }
                    Ok(Err((false, e))) => {
                        peer.reset_channel().await;
                        tracing::warn!(path = AUTH, err = %e, "etcd connection failed");
                    }
                    Ok(Err((true, e))) if is_transport_error(&e) => {
                        peer.reset_channel().await;
                        tracing::warn!(path = AUTH, err = %e, "etcd transport error");
                    }
                    Ok(Err((true, e))) if e.code() == Code::Unavailable => {
                        response_error = Some(e);
                    }
                    Ok(Err((true, e))) => return Err(e.into()),
                    Err(_) => {
                        response_error = Some(*deadline_exceeded());
                    }
                }
            }
            if let Some(e) = response_error {
                return Err(e.into());
            }
            // No request was sent: wait for a peer, as WaitForReady does.
            let retry = tokio::time::Instant::now() + Duration::from_millis(25);
            if retry >= deadline {
                tokio::time::sleep_until(deadline).await;
                return Err(deadline_exceeded());
            }
            tokio::time::sleep_until(retry).await;
        }
    }

    pub async fn unary<Q, A>(&self, path: &'static str, body: &Q) -> Result<A, KvError>
    where
        Q: Message + Default + Clone + 'static,
        A: Message + Default + 'static,
    {
        let token = self.token().await;
        let result = self.raw_unary(path, body, &token).await;
        let result = match result {
            Err(s) if self.has_credentials() && stale_token(&s) => {
                self.authenticate(&token)
                    .await
                    .map_err(|e| KvError::Other(e.to_string()))?;
                self.raw_unary(path, body, &self.token().await).await
            }
            res => res,
        };
        result.map_err(|e| KvError::Other(format!("etcd {path}: {e}")))
    }

    async fn raw_unary<Q, A>(
        &self,
        path: &'static str,
        body: &Q,
        token: &Token,
    ) -> Result<A, Box<Status>>
    where
        Q: Message + Default + Clone + 'static,
        A: Message + Default + 'static,
    {
        let mut backoff = Backoff::new(BackoffConfig {
            min_backoff: Duration::from_secs(1),
            max_backoff: Duration::from_secs(120),
            max_retries: 0,
        });
        let repeatable = path == RANGE || path == AUTH;
        loop {
            let first = self.current.load(Ordering::Relaxed);
            let mut response_error = None;
            for offset in 0..self.peers.len() {
                let idx = (first + offset) % self.peers.len();
                let peer = &self.peers[idx];
                let timeout = self.request_timeout();
                let chan = match tokio::time::timeout(timeout, peer.channel()).await {
                    Ok(Ok(ch)) => ch,
                    Ok(Err(e)) => {
                        tracing::warn!(path, err = %e, "etcd connection failed");
                        continue;
                    }
                    Err(_) => continue,
                };
                let mut client = grpc(chan, UNARY_MAX_RECV);
                let call = async {
                    client
                        .ready()
                        .await
                        .map_err(|e| Status::unavailable(e.to_string()))?;
                    client
                        .unary(
                            request(body.clone(), token),
                            PathAndQuery::from_static(path),
                            ProstCodec::default(),
                        )
                        .await
                        .map(tonic::Response::into_inner)
                };
                match tokio::time::timeout(timeout, call).await {
                    Ok(Ok(resp)) => {
                        self.current.store(idx, Ordering::Relaxed);
                        return Ok(resp);
                    }
                    Ok(Err(e)) if repeatable && is_transport_error(&e) => {
                        peer.reset_channel().await;
                        tracing::warn!(path, err = %e, "etcd transport error");
                        continue;
                    }
                    Ok(Err(e)) if repeatable && e.code() == Code::Unavailable => {
                        response_error = Some(e)
                    }
                    Ok(Err(e)) => return Err(e.into()),
                    Err(_) => {
                        let e = Status::deadline_exceeded("etcd request timed out");
                        if !repeatable {
                            return Err(e.into());
                        }
                        response_error = Some(e);
                    }
                }
            }
            if let Some(e) = response_error {
                return Err(e.into());
            }
            // No request was sent: match WaitForReady, including for mutating RPCs.
            backoff.wait().await;
        }
    }

    pub async fn open_watch(
        &self,
        idx: usize,
        create: WatchCreateRequest,
        token: &Token,
    ) -> Result<Streaming<WatchResponse>, Box<Status>> {
        let open = async {
            let mut client = grpc(
                self.peers[idx]
                    .channel()
                    .await
                    .map_err(|e| Status::unavailable(e.to_string()))?,
                WATCH_MAX_RECV,
            );
            client
                .ready()
                .await
                .map_err(|e| Status::unavailable(e.to_string()))?;
            // Keep the send half open for the lifetime of the bidirectional RPC.
            let outgoing = stream::iter([WatchRequest {
                create_request: Some(create),
            }])
            .chain(stream::pending());
            client
                .streaming(
                    request(outgoing, token),
                    PathAndQuery::from_static(WATCH),
                    ProstCodec::default(),
                )
                .await
                .map(tonic::Response::into_inner)
        };
        let res = tokio::time::timeout(self.request_timeout(), open)
            .await
            .map_err(|_| Status::deadline_exceeded("etcd watch open timed out"))?;
        if let Err(ref e) = res {
            if is_transport_error(e) {
                self.peers[idx].reset_channel().await;
            }
        }
        res.map_err(Box::new)
    }
}
