#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/prom2_range_compat_test.go.

use std::cell::RefCell;
use std::rc::Rc;

use mimir_frontend::querymiddleware::block_internal_functions::ApiError;
use mimir_frontend::querymiddleware::prom2_range_compat::{
    prom2_range_compat_do, Prom2RangeCompatLimits,
};
use mimir_frontend::querymiddleware::results_cache::Response;
use mimir_frontend::querymiddleware::PrometheusRangeQueryRequest;

struct Limits {
    enabled: bool,
}

impl Prom2RangeCompatLimits for Limits {
    fn prom2_range_compat(&self, _tenant_id: &str) -> bool {
        self.enabled
    }
}

fn request(query: &str) -> PrometheusRangeQueryRequest {
    PrometheusRangeQueryRequest::new(
        String::new(),
        vec![],
        100,
        200,
        10,
        Default::default(),
        mimir_promql::parse_expr(query).0,
        Default::default(),
        None,
        String::new(),
        vec![],
    )
}

fn run(
    tenant_ids: &[String],
    limits: &dyn Prom2RangeCompatLimits,
    req: PrometheusRangeQueryRequest,
    seen: Rc<RefCell<Vec<String>>>,
) -> Result<Response, ApiError> {
    prom2_range_compat_do(
        tenant_ids,
        limits,
        req,
        move |req: PrometheusRangeQueryRequest| {
            seen.borrow_mut().push(req.get_query());
            Ok(Response::Prometheus(
                mimir_proto::queryrangepb::new_empty_prometheus_response(),
            ))
        },
    )
}

// Upstream: pkg/frontend/querymiddleware/prom2_range_compat_test.go::TestProm2RangeCompat_Do
#[test]
fn test_prom2_range_compat_do() {
    let tenant = vec!["1234".to_string()];

    let seen = Rc::new(RefCell::new(Vec::new()));
    let res = run(
        &[],
        &Limits { enabled: true },
        request("sum(rate(some_series[1m:1m]))"),
        seen.clone(),
    );
    assert!(res.is_ok());
    assert_eq!(seen.borrow().as_slice(), &["sum(rate(some_series[1m:1m]))"]);

    let seen = Rc::new(RefCell::new(Vec::new()));
    let res = run(
        &tenant,
        &Limits { enabled: false },
        request("sum(rate(some_series[1m:1m]))"),
        seen.clone(),
    );
    assert!(res.is_ok());
    assert_eq!(seen.borrow().as_slice(), &["sum(rate(some_series[1m:1m]))"]);

    let seen = Rc::new(RefCell::new(Vec::new()));
    let res = run(
        &tenant,
        &Limits { enabled: true },
        request("sum(rate(some_series[1m]))"),
        seen.clone(),
    );
    assert!(res.is_ok());
    assert_eq!(seen.borrow().as_slice(), &["sum(rate(some_series[1m]))"]);

    let seen = Rc::new(RefCell::new(Vec::new()));
    let res = run(
        &tenant,
        &Limits { enabled: true },
        request("sum(rate(some_series[1m:1m]))"),
        seen.clone(),
    );
    assert!(res.is_ok());
    assert_eq!(
        seen.borrow().as_slice(),
        &["sum(rate(some_series[1m1ms:1m]))"]
    );
}
