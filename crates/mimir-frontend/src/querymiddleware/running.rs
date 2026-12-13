//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/running.go.

use std::sync::Arc;
use std::time::Duration;

use mimir_common::services::{Service, State};

use super::roundtrip::{APIError, APIErrorType, MiddlewareError, RoundTripper};

pub fn new_frontend_running_round_tripper(
    next: Arc<dyn RoundTripper>,
    service: Arc<dyn Service>,
    timeout: Duration,
) -> Arc<dyn RoundTripper> {
    Arc::new(FrontendRunningRoundTripper {
        next,
        service,
        timeout,
    })
}

struct FrontendRunningRoundTripper {
    next: Arc<dyn RoundTripper>,
    service: Arc<dyn Service>,
    timeout: Duration,
}

impl RoundTripper for FrontendRunningRoundTripper {
    fn round_trip(
        &self,
        req: &http::Request<Vec<u8>>,
    ) -> Result<http::Response<Vec<u8>>, MiddlewareError> {
        await_query_frontend_service_running(self.service.as_ref(), self.timeout)?;
        self.next.round_trip(req)
    }
}

pub async fn await_query_frontend_service_running_async(
    service: &dyn Service,
    timeout: Duration,
) -> Result<(), MiddlewareError> {
    if service.state() == State::Running {
        return Ok(());
    }
    if timeout.is_zero() {
        return Err(unavailable(format!(
            "frontend not running: {}",
            service.state()
        )));
    }
    let wait = service.await_running();
    match tokio::time::timeout(timeout, wait).await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(err)) => Err(unavailable(format!("frontend not running: {err}"))),
        Err(_) => Err(unavailable(format!(
            "frontend not running (is {}), timed out waiting for it to be running after {}",
            service.state(),
            format_go_duration(timeout)
        ))),
    }
}

pub fn await_query_frontend_service_running(
    service: &dyn Service,
    timeout: Duration,
) -> Result<(), MiddlewareError> {
    let runtime = tokio::runtime::Handle::try_current().map_err(|_| {
        unavailable("failed waiting for frontend to be running: no async runtime".to_string())
    })?;
    runtime.block_on(await_query_frontend_service_running_async(service, timeout))
}

fn unavailable(message: String) -> MiddlewareError {
    MiddlewareError::from_api(APIError::new(APIErrorType::Unavailable, message))
}

pub fn format_go_duration(duration: Duration) -> String {
    let millis = duration.as_millis();
    if millis == 0 {
        return "0s".to_string();
    }
    if millis.is_multiple_of(1000) {
        return format!("{}s", millis / 1000);
    }
    format!("{millis}ms")
}
