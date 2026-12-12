//! Ported from go.etcd.io/etcd/client/v3/internal/endpoint/endpoint.go and client.go.
use std::{io, path::Path, sync::Arc, time::Duration};

use hyper_util::rt::TokioIo;
use mimir_config::ingester::EtcdConfig;
use parking_lot::Mutex;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_rustls::{rustls, TlsConnector};
use tonic::transport::{Channel, Endpoint, Uri};

use super::super::{etcd_tls, KvError};

trait Io: AsyncRead + AsyncWrite + Send + Unpin {}
impl<T: AsyncRead + AsyncWrite + Send + Unpin> Io for T {}

#[derive(Clone)]
enum Target {
    Tcp(String, u16),
    Unix(String),
}

pub(super) struct Peer {
    endpoint: Endpoint,
    target: Target,
    tls: Option<(TlsConnector, rustls::pki_types::ServerName<'static>)>,
    channel: Mutex<ChannelSlot>,
}

/// The cached channel and the generation it was installed as. Never locked across an await.
#[derive(Default)]
struct ChannelSlot {
    generation: u64,
    channel: Option<Channel>,
}

impl Peer {
    pub fn from_config(cfg: &EtcdConfig) -> Result<Vec<Self>, KvError> {
        let first = cfg
            .endpoints
            .first()
            .ok_or_else(|| KvError::InvalidConfig("etcd endpoints cannot be empty".into()))?;
        // clientv3 selects credentials once, from the first endpoint, not per dial.
        let secure = if first.starts_with("http://") {
            false
        } else {
            cfg.tls_enabled || first.starts_with("https://") || first.starts_with("unixs:")
        };
        let tls = if cfg.tls_enabled {
            Some(etcd_tls::client_config(cfg))
        } else if secure {
            Some(etcd_tls::default_client_config())
        } else {
            None
        };
        let tls = tls
            .transpose()
            .map_err(|e| KvError::Other(format!("{}: {e}", etcd_tls::TLS_INIT_ERROR_PREFIX)))?
            .filter(|_| secure)
            .map(|mut tls| {
                tls.alpn_protocols = vec![b"h2".to_vec()];
                TlsConnector::from(Arc::new(tls))
            });
        let dial = cfg.dial_timeout.as_std().unwrap_or_default();
        cfg.endpoints
            .iter()
            .map(|address| {
                let (target, name, authority) = if let Some(path) = address
                    .strip_prefix("unix:")
                    .or_else(|| address.strip_prefix("unixs:"))
                {
                    let path = path.strip_prefix("//").unwrap_or(path);
                    let name = Path::new(path)
                        .file_name()
                        .and_then(|s| s.to_str())
                        .ok_or_else(|| {
                            KvError::InvalidConfig("empty etcd unix socket name".into())
                        })?;
                    (
                        Target::Unix(path.into()),
                        name.split_once(':')
                            .map_or(name, |(host, _)| host)
                            .to_owned(),
                        name.to_owned(),
                    )
                } else {
                    let uri: Uri = if address.contains("://") {
                        address.clone()
                    } else {
                        format!("http://{address}")
                    }
                    .parse()
                    .map_err(|e| KvError::InvalidConfig(format!("invalid etcd endpoint: {e}")))?;
                    if !matches!(uri.scheme_str(), Some("http" | "https")) {
                        return Err(KvError::InvalidConfig(
                            "unsupported etcd endpoint scheme".into(),
                        ));
                    }
                    let authority = uri
                        .authority()
                        .ok_or_else(|| KvError::InvalidConfig("missing etcd host".into()))?;
                    let host = authority
                        .host()
                        .trim_start_matches('[')
                        .trim_end_matches(']')
                        .to_owned();
                    (
                        Target::Tcp(
                            host.clone(),
                            authority.port_u16().ok_or_else(|| {
                                KvError::InvalidConfig(
                                    "etcd TCP endpoint requires a numeric port".into(),
                                )
                            })?,
                        ),
                        host,
                        authority.to_string(),
                    )
                };
                let tls = tls
                    .clone()
                    .map(|config| {
                        let name = rustls::pki_types::ServerName::try_from(name).map_err(|e| {
                            KvError::InvalidConfig(format!("invalid etcd TLS name: {e}"))
                        })?;
                        Ok::<_, KvError>((config, name))
                    })
                    .transpose()?;
                // The connector negotiates TLS itself so that the existing etcd-specific root and
                // client-certificate reload rules apply. Set the on-wire origin independently.
                let mut endpoint = Endpoint::from_shared(format!("http://{authority}"))
                    .map_err(|e| KvError::InvalidConfig(e.to_string()))?
                    .http2_keep_alive_interval(Duration::from_secs(10))
                    .keep_alive_while_idle(true);
                if secure {
                    endpoint =
                        endpoint.origin(format!("https://{authority}").parse().map_err(|e| {
                            KvError::InvalidConfig(format!("invalid etcd origin: {e}"))
                        })?);
                }
                if !dial.is_zero() {
                    endpoint = endpoint
                        .connect_timeout(dial)
                        .keep_alive_timeout(dial.saturating_mul(2));
                }
                Ok(Self {
                    endpoint,
                    target,
                    tls,
                    channel: Mutex::default(),
                })
            })
            .collect()
    }

    pub fn clear_channel(&mut self) {
        self.channel.get_mut().channel = None;
    }

    #[cfg(test)]
    pub fn install_channel(&self, channel: Channel) -> u64 {
        let mut slot = self.channel.lock();
        slot.generation += 1;
        slot.channel = Some(channel);
        slot.generation
    }

    /// Drops the cached channel only if it is still the one handed out as `generation`, so a
    /// late failure on an old channel cannot evict its replacement.
    pub fn invalidate_channel(&self, generation: u64) {
        let mut slot = self.channel.lock();
        if slot.generation == generation {
            slot.channel = None;
        }
    }

    /// Returns the cached channel with its generation, dialing outside the lock when empty.
    pub async fn channel(&self) -> Result<(u64, Channel), tonic::transport::Error> {
        if let Some(cached) = self.cached() {
            return Ok(cached);
        }
        let channel = self.connect().await?;
        let mut slot = self.channel.lock();
        if let Some(existing) = &slot.channel {
            return Ok((slot.generation, existing.clone()));
        }
        slot.generation += 1;
        slot.channel = Some(channel.clone());
        Ok((slot.generation, channel))
    }

    fn cached(&self) -> Option<(u64, Channel)> {
        let slot = self.channel.lock();
        slot.channel.clone().map(|ch| (slot.generation, ch))
    }

    async fn connect(&self) -> Result<Channel, tonic::transport::Error> {
        let target = self.target.clone();
        let tls = self.tls.clone();
        self.endpoint
            .connect_with_connector(tower::service_fn(move |_: Uri| {
                let target = target.clone();
                let tls = tls.clone();
                async move {
                    let mut stream: Box<dyn Io> = match target {
                        Target::Tcp(host, port) => {
                            let s = tokio::net::TcpStream::connect((host.as_str(), port))
                                .await?;
                            s.set_nodelay(true)?;
                            Box::new(s)
                        }
                        Target::Unix(path) => {
                            Box::new(tokio::net::UnixStream::connect(path).await?)
                        }
                    };
                    if let Some((tls, name)) = tls {
                        let secured = tls.connect(name, stream).await?;
                        if secured.get_ref().1.alpn_protocol() != Some(b"h2") {
                            return Err(io::Error::new(
                                io::ErrorKind::InvalidData,
                                "etcd TLS connection did not negotiate h2",
                            ));
                        }
                        stream = Box::new(secured);
                    }
                    Ok::<_, io::Error>(TokioIo::new(stream))
                }
            }))
            .await
    }
}
