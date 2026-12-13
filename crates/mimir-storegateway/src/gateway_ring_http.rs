//! Ported from github.com/grafana/mimir/pkg/storegateway/gateway_ring_http.go

use std::fmt::Write as _;
use std::sync::Arc;

use mimir_ring::ring::Ring;

pub struct RingStatusPage {
    pub status: u16,
    pub message: String,
    pub body: String,
}

pub fn ring_http_response(ring: &Arc<Ring>, accept: &str) -> RingStatusPage {
    let desc = ring.desc_snapshot();
    let now = chrono::Utc::now();
    if accept.contains("application/json") {
        let mut ids: Vec<_> = desc.ingesters.keys().cloned().collect();
        ids.sort();
        let shards: Vec<String> = ids
            .into_iter()
            .map(|id| {
                let inst = &desc.ingesters[&id];
                let state = mimir_ring::ring::model::InstanceDescExt::state_display(inst);
                format!(
                    "{{\"id\":\"{}\",\"state\":\"{}\",\"address\":\"{}\",\"zone\":\"{}\",\"tokens\":{}}}",
                    json_escape(&id),
                    json_escape(&state),
                    json_escape(&inst.addr),
                    json_escape(&inst.zone),
                    inst.tokens.len()
                )
            })
            .collect();
        return RingStatusPage {
            status: 200,
            message: String::new(),
            body: format!(
                "{{\"shards\":[{}],\"now\":\"{}\"}}",
                shards.join(","),
                now.to_rfc3339_opts(chrono::SecondsFormat::Nanos, true)
            ),
        };
    }
    let mut body = String::from("<!DOCTYPE html>\n<html>\n<head>\n    <meta charset=\"UTF-8\">\n    <title>Store Gateway Ring</title>\n</head>\n<body>\n<h1>Store Gateway Ring</h1>\n");
    let _ = writeln!(
        body,
        "<p>{} store-gateway instances</p>\n<p>Ring Status</p>",
        desc.ingesters.len()
    );
    body.push_str("</body>\n</html>");
    RingStatusPage {
        status: 200,
        message: String::new(),
        body,
    }
}

fn json_escape(s: &str) -> String {
    s.replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

pub fn render_ring_status_message(message: &str) -> String {
    format!(
        "<!DOCTYPE html>\n<html>\n<head>\n    <meta charset=\"UTF-8\">\n    <title>Store Gateway Ring</title>\n</head>\n<body>\n<h1>Store Gateway Ring</h1>\n<p>{message}</p>\n</body>\n</html>"
    )
}

pub fn ring_handler(ring: &Arc<Ring>, running: bool, accept: &str) -> (u16, String) {
    if !running {
        return (
            200,
            render_ring_status_message("Store gateway is not running yet."),
        );
    }
    let page = ring_http_response(ring, accept);
    (page.status, page.body)
}
