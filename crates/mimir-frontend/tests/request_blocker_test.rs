#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/request_blocker_test.go.

use mimir_frontend::querymiddleware::request_blocker::{
    is_blocked, new_request_blocked_error, BlockedRequest, BlockedRequestQueryParam, HttpRequest,
};

fn rules() -> Vec<BlockedRequest> {
    vec![
        BlockedRequest {
            path: "/blocked-by-path".to_string(),
            ..Default::default()
        },
        BlockedRequest {
            method: "POST".to_string(),
            ..Default::default()
        },
        BlockedRequest {
            query_params: [(
                "foo".to_string(),
                BlockedRequestQueryParam {
                    value: "bar".to_string(),
                    is_regexp: false,
                },
            )]
            .into_iter()
            .collect(),
            ..Default::default()
        },
        BlockedRequest {
            path: "/blocked-by-path2".to_string(),
            method: "GET".to_string(),
            query_params: [(
                "foo".to_string(),
                BlockedRequestQueryParam {
                    value: "bar2".to_string(),
                    is_regexp: false,
                },
            )]
            .into_iter()
            .collect(),
        },
        BlockedRequest {
            path: "/block-by-query-regexp".to_string(),
            method: "GET".to_string(),
            query_params: [(
                "foo".to_string(),
                BlockedRequestQueryParam {
                    value: ".*hello.*".to_string(),
                    is_regexp: true,
                },
            )]
            .into_iter()
            .collect(),
        },
        // Invalid regexp should not block anything.
        BlockedRequest {
            query_params: [(
                "foo".to_string(),
                BlockedRequestQueryParam {
                    value: r"ar".to_string(),
                    is_regexp: true,
                },
            )]
            .into_iter()
            .collect(),
            ..Default::default()
        },
    ]
}

#[test]
fn query_matches_first_valid_url_decoded_value() {
    for (url, expected) in [
        ("/?foo=safe&foo=bar", false),
        ("/?%66oo=b%61r&foo=safe", true),
        ("/?foo=&foo=bar", false),
        ("/?foo&foo=bar", false),
        ("/?foo=%zz&foo=bar", true),
        ("/?foo=bad;pair&foo=bar", true),
    ] {
        assert_eq!(check("GET", url), expected, "{url}");
    }
    let req = HttpRequest::from_url("POST", "/?spaced+key=A%2BB+C");
    assert_eq!(req.query_params[b"spaced key".as_slice()], b"A+B C");
}

fn check(method: &str, url: &str) -> bool {
    let request = HttpRequest::from_url(method, url);
    is_blocked(&rules(), &request).is_some()
}

// Upstream: pkg/frontend/querymiddleware/request_blocker_test.go::TestRequestBlocker_IsBlocked
#[test]
fn test_request_blocker_is_blocked() {
    let cases = [
        ("request is not blocked", "GET", "/not-blocked", false),
        (
            "request is blocked by path",
            "GET",
            "/blocked-by-path",
            true,
        ),
        ("request is blocked by method", "POST", "/not-blocked", true),
        (
            "request is blocked by query params",
            "GET",
            "/not-blocked?foo=bar",
            true,
        ),
        (
            "request is blocked by path, method and query params",
            "GET",
            "/blocked-by-path2?foo=bar2",
            true,
        ),
        (
            "request does not fully match blocked request (different method)",
            "DELETE",
            "/blocked-by-path2?foo=bar2",
            false,
        ),
        (
            "request does not fully match blocked request (different query params)",
            "GET",
            "/blocked-by-path2?foo=bar3",
            false,
        ),
        (
            "request does not fully match blocked request (different path)",
            "GET",
            "/blocked-by-path3?foo=bar2",
            false,
        ),
        (
            "regexp does not match",
            "GET",
            "/block-by-query-regexp?foo=test",
            false,
        ),
        (
            "regexp matches",
            "GET",
            "/block-by-query-regexp?foo=my-value-hello-test",
            true,
        ),
    ];
    for (name, method, url, expected) in cases {
        assert_eq!(check(method, url), expected, "case: {name}");
    }

    let err = new_request_blocked_error();
    assert_eq!(
        err.message,
        "the request has been blocked by the cluster administrator (err-mimir-request-blocked)"
    );
}
