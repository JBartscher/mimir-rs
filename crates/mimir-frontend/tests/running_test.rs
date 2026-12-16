#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/running_test.go.

use std::sync::Arc;
use std::time::Duration;

use mimir_common::services::{ManagedBasicService, Service, ServiceContext, ServiceError};
use mimir_frontend::querymiddleware::running::{
    await_query_frontend_service_running_async, format_go_duration,
};

fn service(starting: bool, release: Arc<tokio::sync::Notify>) -> Arc<ManagedBasicService> {
    let start_release = release.clone();
    let start: mimir_common::services::StartingFn = Box::new(move |_ctx: ServiceContext| {
        let start_release = start_release.clone();
        Box::pin(async move {
            if starting {
                start_release.notified().await;
            }
            Ok::<(), ServiceError>(())
        })
    });
    let run: mimir_common::services::RunningFn = Box::new(move |ctx: ServiceContext| {
        Box::pin(async move {
            ctx.canceled().await;
            Ok::<(), ServiceError>(())
        })
    });
    ManagedBasicService::new(Some(start), Some(run), None)
}

// Upstream: pkg/frontend/querymiddleware/running_test.go::TestAwaitQueryFrontendServiceRunning_ServiceIsReady
#[tokio::test]
async fn test_await_query_frontend_service_running_service_is_ready() {
    let service = service(false, Arc::new(tokio::sync::Notify::new()));
    service.start_async(ServiceContext::background()).await.ok();
    service.await_running().await.ok();
    assert!(
        await_query_frontend_service_running_async(service.as_ref(), Duration::from_secs(1))
            .await
            .is_ok()
    );
}

// Upstream: pkg/frontend/querymiddleware/running_test.go::TestAwaitQueryFrontendServiceRunning_ServiceIsNotReadyWaitDisabled
#[tokio::test]
async fn test_await_query_frontend_service_running_service_is_not_ready_wait_disabled() {
    let service = service(true, Arc::new(tokio::sync::Notify::new()));
    service.start_async(ServiceContext::background()).await.ok();
    let err = await_query_frontend_service_running_async(service.as_ref(), Duration::ZERO)
        .await
        .expect_err("frontend must not be running");
    assert_eq!(err.to_string(), "frontend not running: Starting");
}

// Upstream: pkg/frontend/querymiddleware/running_test.go::TestAwaitQueryFrontendServiceRunning_ServiceIsNotReadyInitially
#[tokio::test]
async fn test_await_query_frontend_service_running_service_is_not_ready_initially() {
    let release = Arc::new(tokio::sync::Notify::new());
    let service = service(true, release.clone());
    service.start_async(ServiceContext::background()).await.ok();
    let release_task = release.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(20)).await;
        release_task.notify_one();
    });
    assert!(
        await_query_frontend_service_running_async(service.as_ref(), Duration::from_secs(1))
            .await
            .is_ok()
    );
}

// Upstream: pkg/frontend/querymiddleware/running_test.go::TestAwaitQueryFrontendServiceRunning_ServiceIsNotReadyAfterTimeout
#[tokio::test]
async fn test_await_query_frontend_service_running_service_is_not_ready_after_timeout() {
    let service = service(true, Arc::new(tokio::sync::Notify::new()));
    service.start_async(ServiceContext::background()).await.ok();
    let err =
        await_query_frontend_service_running_async(service.as_ref(), Duration::from_millis(10))
            .await
            .expect_err("frontend must time out");
    assert_eq!(
        err.to_string(),
        "frontend not running (is Starting), timed out waiting for it to be running after 10ms"
    );
    assert_eq!(format_go_duration(Duration::from_millis(10)), "10ms");
}
