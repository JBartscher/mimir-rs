//! Ported from google.golang.org/grpc/internal/transport/http2_client.go (NewWithProto).

use std::future::Future;
use std::pin::Pin;
use std::task::{ready, Context, Poll};

use bytes::Bytes;
use http_body_util::{BodyExt, BodyStream, StreamBody};
use tokio_stream::StreamExt;
use tonic::body::BoxBody;
use tonic::client::GrpcService;
use tonic::codegen::{http, Body, Service, StdError};
use tonic::Status;

#[derive(Clone, Debug)]
pub(crate) struct CheckedTransport<T>(pub(crate) T);

pub(crate) struct CheckedFuture<F>(Pin<Box<F>>);

impl<T> Service<http::Request<BoxBody>> for CheckedTransport<T>
where
    T: GrpcService<BoxBody>,
    T::ResponseBody: Body<Data = Bytes> + Send + 'static,
    <T::ResponseBody as Body>::Error: Into<StdError>,
{
    type Response = http::Response<BoxBody>;
    type Error = Status;
    type Future = CheckedFuture<T::Future>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.0
            .poll_ready(cx)
            .map_err(|e| Status::from_error(e.into()))
    }

    fn call(&mut self, req: http::Request<BoxBody>) -> Self::Future {
        CheckedFuture(Box::pin(self.0.call(req)))
    }
}

fn check(headers: &mut http::HeaderMap) -> Option<Status> {
    let error = crate::grpcutil::wire_error(headers);
    // Don't let tonic try to decode ignored (possibly malformed) binary details a second time.
    if error.is_none() && headers.contains_key(Status::GRPC_STATUS) {
        headers.remove(Status::GRPC_STATUS_DETAILS);
    }
    error
}

impl<F, B, E> Future for CheckedFuture<F>
where
    F: Future<Output = Result<http::Response<B>, E>>,
    E: Into<StdError>,
    B: Body<Data = Bytes> + Send + 'static,
    B::Error: Into<StdError>,
{
    type Output = Result<http::Response<BoxBody>, Status>;

    #[allow(clippy::result_large_err)]
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut response =
            ready!(self.0.as_mut().poll(cx)).map_err(|e| Status::from_error(e.into()))?;
        if let Some(status) = check(response.headers_mut()) {
            return Poll::Ready(Err(status));
        }
        Poll::Ready(Ok(response.map(|body| {
            let frames = BodyStream::new(body).map(|frame| {
                let mut frame = frame.map_err(|e| Status::from_error(e.into()))?;
                if let Some(status) = frame.trailers_mut().and_then(check) {
                    return Err(status);
                }
                Ok(frame)
            });
            StreamBody::new(frames).boxed_unsync()
        })))
    }
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;
    use std::future::{ready, Ready};

    use super::*;
    use crate::grpcutil::{error_to_status_code, is_canceled};
    use crate::grpcutilpb::google_rpc;
    use crate::schedulerpb::scheduler_for_querier_client::SchedulerForQuerierClient;
    use prost::Message;

    struct Reply(Option<http::Response<BoxBody>>);
    impl Service<http::Request<BoxBody>> for Reply {
        type Error = Infallible;
        type Response = http::Response<BoxBody>;
        type Future = Ready<Result<Self::Response, Self::Error>>;
        fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }
        fn call(&mut self, _: http::Request<BoxBody>) -> Self::Future {
            ready(Ok(self.0.take().unwrap()))
        }
    }

    #[tokio::test]
    async fn scheduler_checks_headers_and_trailers_before_tonic_discards_raw_code() {
        for trailers in [false, true] {
            for (raw, embedded, expected) in
                [(1, 1, 1), (14, 1, 13), (429, 429, 429), (429, 503, 13)]
            {
                let details = google_rpc::Status {
                    code: embedded,
                    message: "embedded".into(),
                    details: vec![],
                };
                let mut response = Status::with_details(
                    tonic::Code::Unknown,
                    "outer",
                    details.encode_to_vec().into(),
                )
                .into_http();
                response
                    .headers_mut()
                    .insert(Status::GRPC_STATUS, raw.into());
                if trailers {
                    let headers = std::mem::take(response.headers_mut());
                    response = http::Response::new(tonic::body::boxed(
                        http_body_util::Empty::<Bytes>::new()
                            .with_trailers(ready(Some(Ok(headers)))),
                    ));
                }
                let mut client = SchedulerForQuerierClient::new(Reply(Some(response)));
                let result = client.querier_loop(tokio_stream::empty()).await;
                let status = if trailers {
                    result.unwrap().into_inner().message().await.unwrap_err()
                } else {
                    result.unwrap_err()
                };
                assert_eq!(error_to_status_code(Some(&status)), expected);
                assert_eq!(is_canceled(Some(&status)), expected == 1);
            }
        }
    }
}
