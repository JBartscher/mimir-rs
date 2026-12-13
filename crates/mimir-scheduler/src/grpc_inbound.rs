//! Scheduler receive-side compression (dskit/grpcencoding/snappy, pkg/util/grpcencoding/s2).

use std::io;
use std::task::{Context, Poll};

use axum::body::Body;
use axum::http::{header, Request};
use bytes::Bytes;
use futures::{io::AsyncReadExt, stream, TryStreamExt};
use mimir_proto::{s2, snappy};
use tonic::body::BoxBody;
use tonic::server::NamedService;
use tonic::Status;
use tower::Service;

#[derive(Clone)]
pub struct SchedulerServer<S> {
    inner: S,
    max_recv: usize,
}

impl<S> SchedulerServer<S> {
    pub(super) fn new(inner: S, max_recv: usize) -> Self {
        Self { inner, max_recv }
    }
}

impl<S: NamedService> NamedService for SchedulerServer<S> {
    const NAME: &'static str = S::NAME;
}

impl<S: Service<Request<BoxBody>>> Service<Request<BoxBody>> for SchedulerServer<S> {
    type Response = S::Response;
    type Error = S::Error;
    type Future = S::Future;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, mut req: Request<BoxBody>) -> Self::Future {
        let codec = match req.headers().get("grpc-encoding").map(|v| v.as_bytes()) {
            Some(b"snappy") => Framing::Snappy,
            Some(b"s2") => Framing::S2,
            _ => return self.inner.call(req),
        };
        req.headers_mut().remove("grpc-encoding");
        req.headers_mut().remove(header::CONTENT_LENGTH);
        self.inner
            .call(req.map(|body| decode_messages(body, codec, self.max_recv)))
    }
}

#[derive(Clone, Copy)]
enum Framing {
    Snappy,
    S2,
}

fn decode_messages(body: BoxBody, codec: Framing, limit: usize) -> BoxBody {
    let reader = Body::new(body)
        .into_data_stream()
        .map_err(io::Error::other)
        .into_async_read();
    let messages = stream::try_unfold(reader, move |mut reader| async move {
        let mut header = [0; 5];
        if reader.read(&mut header[..1]).await.map_err(read_error)? == 0 {
            return Ok::<_, Status>(None);
        }
        reader
            .read_exact(&mut header[1..])
            .await
            .map_err(read_error)?;
        let [flag, a, b, c, d] = header;
        let len = u32::from_be_bytes([a, b, c, d]) as usize;
        if len > limit {
            return Err(Status::resource_exhausted(format!(
                "grpc: received message larger than max ({len} vs. {limit})"
            )));
        }
        let mut data = if flag == 0 {
            header.to_vec()
        } else {
            Vec::new()
        };
        let read = (&mut reader)
            .take(len as u64)
            .read_to_end(&mut data)
            .await
            .map_err(read_error)?;
        if read != len {
            return Err(Status::internal("unexpected EOF"));
        }
        if flag == 0 {
            return Ok(Some((Bytes::from(data), reader)));
        }
        let mut frame = vec![0; 5];
        match flag {
            1 => {
                let result = match codec {
                    Framing::Snappy => {
                        snappy::decompress_framed_bounded_into(&data, &mut frame, limit).map(|_| ())
                    }
                    Framing::S2 => s2::decompress_framed_into(&data, &mut frame, limit),
                };
                result.map_err(|e| {
                    if e.get_ref()
                        .is_some_and(|cause| cause.is::<snappy::DecompressLimitExceeded>())
                    {
                        Status::resource_exhausted(format!(
                            "grpc: received message after decompression larger than max {limit}"
                        ))
                    } else {
                        Status::internal(format!(
                            "grpc: failed to decompress the received message: {e}"
                        ))
                    }
                })?;
            }
            _ => {
                return Err(Status::internal(format!(
                    "grpc: received unexpected payload format {flag}"
                )))
            }
        }
        let size = u32::try_from(frame.len() - 5)
            .map_err(|_| Status::resource_exhausted("decoded message exceeds framing limit"))?;
        frame[1..5].copy_from_slice(&size.to_be_bytes());
        Ok(Some((Bytes::from(frame), reader)))
    });
    tonic::body::boxed(Body::from_stream(messages))
}

fn read_error(e: io::Error) -> Status {
    if e.kind() == io::ErrorKind::UnexpectedEof {
        Status::internal("unexpected EOF")
    } else {
        Status::from_error(Box::new(e))
    }
}
