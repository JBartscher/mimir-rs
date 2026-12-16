#![allow(clippy::unwrap_used)]
//! Query-scheduler ring responses from pkg/scheduler/scheduler.go::RingHandler.

mod support;

use axum::body::{to_bytes, Body};
use axum::http::{header, HeaderMap, Request, StatusCode};
use mimir_scheduler::http::{ring_handler_async, ring_handler_post};

#[tokio::test]
async fn disabled_ring_get_and_post_return_the_same_status_page() {
    let test = support::setup_scheduler(None, |_| {}).await;
    let get = ring_handler_async(&test.scheduler, &HeaderMap::new(), None).await;
    let post = ring_handler_post(
        &test.scheduler,
        Request::post("/query-scheduler/ring")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    for response in [&get, &post] {
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()[header::CONTENT_TYPE], "text/html");
    }
    let get = to_bytes(get.into_body(), 4096).await.unwrap();
    assert!(std::str::from_utf8(&get)
        .unwrap()
        .contains("Query-scheduler hash ring is disabled."));
    assert_eq!(get, to_bytes(post.into_body(), 4096).await.unwrap());
}
