//! Ported from net/http fs.go (FileServer, serveFile, serveContent, parseRange, checkPreconditions, dirList).

use axum::body::Body;
use axum::http::{header, HeaderMap, HeaderValue, Method, StatusCode};
use axum::response::Response;
use rand::Rng;

use crate::http::ExplicitContentLength;

pub(crate) enum Node {
    File {
        content: &'static [u8],
        content_type: &'static str,
    },
    Dir(Vec<(&'static str, Node)>),
}

pub(crate) struct FileRequest<'a> {
    pub method: &'a Method,
    pub headers: &'a HeaderMap,
    pub path: &'a str,
    pub raw_query: Option<&'a str>,
}

const INDEX_PAGE: &str = "/index.html";

fn go_path_clean(p: &str) -> String {
    if p.is_empty() {
        return ".".to_string();
    }
    let rooted = p.starts_with('/');
    let mut out: Vec<&str> = Vec::new();
    for seg in p.split('/') {
        match seg {
            "" | "." => {}
            ".." => {
                if out.last().is_some_and(|s| *s != "..") {
                    out.pop();
                } else if !rooted {
                    out.push("..");
                }
            }
            s => out.push(s),
        }
    }
    let joined = out.join("/");
    match (rooted, joined.is_empty()) {
        (true, _) => format!("/{joined}"),
        (false, true) => ".".to_string(),
        (false, false) => joined,
    }
}

fn go_path_base(p: &str) -> String {
    if p.is_empty() {
        return ".".to_string();
    }
    let trimmed = p.trim_end_matches('/');
    if trimmed.is_empty() {
        return "/".to_string();
    }
    match trimmed.rfind('/') {
        Some(i) => trimmed[i + 1..].to_string(),
        None => trimmed.to_string(),
    }
}

fn lookup<'a>(root: &'a Node, clean: &str) -> Option<&'a Node> {
    let mut cur = root;
    for seg in clean.split('/').filter(|s| !s.is_empty()) {
        match cur {
            Node::Dir(children) => {
                cur = &children.iter().find(|(name, _)| *name == seg)?.1;
            }
            Node::File { .. } => return None,
        }
    }
    Some(cur)
}

fn not_found() -> Response {
    plain_error("404 page not found", StatusCode::NOT_FOUND)
}

fn plain_error(text: &str, status: StatusCode) -> Response {
    let mut resp = Response::new(Body::from(format!("{text}\n")));
    *resp.status_mut() = status;
    let h = resp.headers_mut();
    h.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    h.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    resp
}

fn local_redirect(req: &FileRequest<'_>, new_path: &str) -> Response {
    let mut target = new_path.to_string();
    if let Some(q) = req.raw_query.filter(|q| !q.is_empty()) {
        target.push('?');
        target.push_str(q);
    }
    let mut resp = Response::new(Body::empty());
    *resp.status_mut() = StatusCode::MOVED_PERMANENTLY;
    if let Ok(v) = HeaderValue::from_str(&target) {
        resp.headers_mut().insert(header::LOCATION, v);
    }
    resp
}

pub(crate) fn serve(root: &Node, req: &FileRequest<'_>) -> Response {
    let url = if req.path.starts_with('/') {
        req.path.to_string()
    } else {
        format!("/{}", req.path)
    };
    let name = go_path_clean(&url);

    if url.ends_with(INDEX_PAGE) {
        return local_redirect(req, "./");
    }
    let Some(node) = lookup(root, &name) else {
        return not_found();
    };
    match node {
        Node::Dir(_) => {
            if !url.ends_with('/') {
                return local_redirect(req, &format!("{}/", go_path_base(&url)));
            }
        }
        Node::File { .. } => {
            if url.ends_with('/') {
                return local_redirect(req, &format!("../{}", go_path_base(&url)));
            }
        }
    }
    let node = match node {
        Node::Dir(_) => {
            let index = format!("{}{}", name.trim_end_matches('/'), INDEX_PAGE);
            match lookup(root, &index) {
                Some(file @ Node::File { .. }) => file,
                _ => node,
            }
        }
        _ => node,
    };
    match node {
        Node::Dir(children) => dir_list(children),
        Node::File {
            content,
            content_type,
        } => serve_content(req, content_type, content),
    }
}

fn dir_list(children: &[(&'static str, Node)]) -> Response {
    let mut entries: Vec<(String, bool)> = children
        .iter()
        .map(|(n, node)| (n.to_string(), matches!(node, Node::Dir(_))))
        .collect();
    entries.sort();
    let mut body = String::from(
        "<!doctype html>\n<meta name=\"viewport\" content=\"width=device-width\">\n<pre>\n",
    );
    for (name, is_dir) in entries {
        let name = if is_dir { format!("{name}/") } else { name };
        body.push_str(&format!("<a href=\"{name}\">{name}</a>\n"));
    }
    body.push_str("</pre>\n");
    let mut resp = Response::new(Body::from(body));
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/html; charset=utf-8"),
    );
    resp
}

fn trim_string(s: &str) -> &str {
    s.trim_matches(|c| matches!(c, ' ' | '\t' | '\n' | '\r'))
}

fn scan_etag(s: &str) -> (&str, &str) {
    let s = trim_string(s);
    let start = if s.starts_with("W/") { 2 } else { 0 };
    let b = s.as_bytes();
    if b.len() - start.min(b.len()) < 2 || b[start] != b'"' {
        return ("", "");
    }
    for i in start + 1..b.len() {
        match b[i] {
            0x21 | 0x23..=0x7e | 0x80..=0xff => {}
            b'"' => return (&s[..=i], &s[i + 1..]),
            _ => return ("", ""),
        }
    }
    ("", "")
}

#[derive(PartialEq)]
enum Cond {
    True,
    False,
    None,
}

fn header_value<'a>(headers: &'a HeaderMap, name: &str) -> &'a str {
    headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
}

fn check_if_match(headers: &HeaderMap) -> Cond {
    let mut im = header_value(headers, "if-match");
    if im.is_empty() {
        return Cond::None;
    }
    loop {
        im = trim_string(im);
        if im.is_empty() {
            break;
        }
        if let Some(rest) = im.strip_prefix(',') {
            im = rest;
            continue;
        }
        if im.starts_with('*') {
            return Cond::True;
        }
        let (etag, remain) = scan_etag(im);
        if etag.is_empty() {
            break;
        }
        im = remain;
    }
    Cond::False
}

fn check_if_none_match(headers: &HeaderMap) -> Cond {
    let mut inm = header_value(headers, "if-none-match");
    if inm.is_empty() {
        return Cond::None;
    }
    loop {
        inm = trim_string(inm);
        if inm.is_empty() {
            break;
        }
        if let Some(rest) = inm.strip_prefix(',') {
            inm = rest;
            continue;
        }
        if inm.starts_with('*') {
            return Cond::False;
        }
        let (etag, remain) = scan_etag(inm);
        if etag.is_empty() {
            break;
        }
        inm = remain;
    }
    Cond::True
}

fn empty_response(status: StatusCode) -> Response {
    let mut resp = Response::new(Body::empty());
    *resp.status_mut() = status;
    resp
}

struct HttpRange {
    start: i64,
    length: i64,
}

const ERR_NO_OVERLAP: &str = "invalid range: failed to overlap";

fn parse_range(s: &str, size: i64) -> Result<Vec<HttpRange>, &'static str> {
    if s.is_empty() {
        return Ok(Vec::new());
    }
    let Some(spec) = s.strip_prefix("bytes=") else {
        return Err("invalid range");
    };
    let mut ranges = Vec::new();
    let mut no_overlap = false;
    for ra in spec.split(',') {
        let ra = trim_string(ra);
        if ra.is_empty() {
            continue;
        }
        let Some((start, end)) = ra.split_once('-') else {
            return Err("invalid range");
        };
        let (start, end) = (trim_string(start), trim_string(end));
        if start.is_empty() {
            if end.is_empty() || end.starts_with('-') {
                return Err("invalid range");
            }
            let mut i = go_parse_int(end).ok_or("invalid range")?;
            if i < 0 {
                return Err("invalid range");
            }
            if i > size {
                i = size;
            }
            ranges.push(HttpRange {
                start: size - i,
                length: i,
            });
        } else {
            let i = go_parse_int(start).ok_or("invalid range")?;
            if i < 0 {
                return Err("invalid range");
            }
            if i >= size {
                no_overlap = true;
                continue;
            }
            let length = if end.is_empty() {
                size - i
            } else {
                let mut e = go_parse_int(end).ok_or("invalid range")?;
                if i > e {
                    return Err("invalid range");
                }
                if e >= size {
                    e = size - 1;
                }
                e - i + 1
            };
            ranges.push(HttpRange { start: i, length });
        }
    }
    if no_overlap && ranges.is_empty() {
        return Err(ERR_NO_OVERLAP);
    }
    Ok(ranges)
}

fn go_parse_int(s: &str) -> Option<i64> {
    let digits = s.strip_prefix(['+', '-']).unwrap_or(s);
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    s.parse::<i64>().ok()
}

fn content_range(r: &HttpRange, size: i64) -> String {
    format!("bytes {}-{}/{}", r.start, r.start + r.length - 1, size)
}

fn random_boundary() -> String {
    let mut b = [0u8; 30];
    rand::thread_rng().fill(&mut b);
    b.iter().map(|x| format!("{x:02x}")).collect()
}

fn serve_content(
    req: &FileRequest<'_>,
    content_type: &'static str,
    content: &'static [u8],
) -> Response {
    let headers = req.headers;
    let get_or_head = req.method == Method::GET || req.method == Method::HEAD;

    if check_if_match(headers) == Cond::False {
        return empty_response(StatusCode::PRECONDITION_FAILED);
    }
    if check_if_none_match(headers) == Cond::False {
        return if get_or_head {
            empty_response(StatusCode::NOT_MODIFIED)
        } else {
            empty_response(StatusCode::PRECONDITION_FAILED)
        };
    }
    let mut range_header = header_value(headers, "range");
    if !range_header.is_empty() && get_or_head && !header_value(headers, "if-range").is_empty() {
        range_header = "";
    }

    let size = content.len() as i64;
    let ranges = match parse_range(range_header, size) {
        Ok(r) => r,
        Err(ERR_NO_OVERLAP) if size == 0 => Vec::new(),
        Err(err) => {
            let mut resp = plain_error(err, StatusCode::RANGE_NOT_SATISFIABLE);
            if err == ERR_NO_OVERLAP {
                if let Ok(v) = HeaderValue::from_str(&format!("bytes */{size}")) {
                    resp.headers_mut().insert(header::CONTENT_RANGE, v);
                }
            }
            return resp;
        }
    };
    let ranges = if ranges.iter().map(|r| r.length).sum::<i64>() > size {
        Vec::new()
    } else {
        ranges
    };

    let mut status = StatusCode::OK;
    let mut ctype = content_type.to_string();
    let mut extra_range_header: Option<String> = None;
    let body: Vec<u8> = match ranges.len() {
        0 => content.to_vec(),
        1 => {
            let ra = &ranges[0];
            status = StatusCode::PARTIAL_CONTENT;
            extra_range_header = Some(content_range(ra, size));
            content[ra.start as usize..(ra.start + ra.length) as usize].to_vec()
        }
        _ => {
            status = StatusCode::PARTIAL_CONTENT;
            let boundary = random_boundary();
            let mut out = Vec::new();
            for (i, ra) in ranges.iter().enumerate() {
                if i == 0 {
                    out.extend_from_slice(format!("--{boundary}\r\n").as_bytes());
                } else {
                    out.extend_from_slice(format!("\r\n--{boundary}\r\n").as_bytes());
                }
                out.extend_from_slice(
                    format!(
                        "Content-Range: {}\r\nContent-Type: {}\r\n\r\n",
                        content_range(ra, size),
                        ctype
                    )
                    .as_bytes(),
                );
                out.extend_from_slice(&content[ra.start as usize..(ra.start + ra.length) as usize]);
            }
            out.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());
            ctype = format!("multipart/byteranges; boundary={boundary}");
            out
        }
    };

    let body_len = body.len();
    let mut resp = Response::new(if req.method == Method::HEAD {
        Body::empty()
    } else {
        Body::from(body)
    });
    *resp.status_mut() = status;
    let h = resp.headers_mut();
    if let Ok(v) = HeaderValue::from_str(&ctype) {
        h.insert(header::CONTENT_TYPE, v);
    }
    if let Some(cr) = extra_range_header.and_then(|s| HeaderValue::from_str(&s).ok()) {
        h.insert(header::CONTENT_RANGE, cr);
    }
    h.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    h.insert(header::CONTENT_LENGTH, HeaderValue::from(body_len));
    resp.extensions_mut().insert(ExplicitContentLength);
    resp
}

#[cfg(test)]
mod tests {
    use super::*;

    const PNG: &[u8] = b"0123456789abcdefghij";

    fn tree() -> Node {
        Node::Dir(vec![(
            "static",
            Node::Dir(vec![
                (
                    "a.png",
                    Node::File {
                        content: PNG,
                        content_type: "image/png",
                    },
                ),
                (
                    "fonts",
                    Node::Dir(vec![(
                        "f.woff",
                        Node::File {
                            content: b"woff",
                            content_type: "font/woff",
                        },
                    )]),
                ),
            ]),
        )])
    }

    fn get(path: &str, hdrs: &[(&str, &str)]) -> Response {
        let mut headers = HeaderMap::new();
        for (k, v) in hdrs {
            headers.insert(
                axum::http::HeaderName::from_bytes(k.as_bytes()).expect("header name"),
                HeaderValue::from_str(v).expect("header value"),
            );
        }
        serve(
            &tree(),
            &FileRequest {
                method: &Method::GET,
                headers: &headers,
                path,
                raw_query: None,
            },
        )
    }

    async fn body(resp: Response) -> Vec<u8> {
        axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .expect("body")
            .to_vec()
    }

    #[tokio::test]
    async fn range_request_returns_206_with_content_range() {
        let resp = get("/static/a.png", &[("range", "bytes=0-7")]);
        assert_eq!(resp.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(resp.headers()["content-range"], "bytes 0-7/20");
        assert_eq!(resp.headers()["content-length"], "8");
        assert_eq!(resp.headers()["accept-ranges"], "bytes");
        assert_eq!(body(resp).await, b"01234567");
    }

    #[tokio::test]
    async fn suffix_and_open_ended_ranges() {
        let resp = get("/static/a.png", &[("range", "bytes=-5")]);
        assert_eq!(resp.headers()["content-range"], "bytes 15-19/20");
        let resp = get("/static/a.png", &[("range", "bytes=18-")]);
        assert_eq!(resp.headers()["content-range"], "bytes 18-19/20");
    }

    #[tokio::test]
    async fn unsatisfiable_and_malformed_ranges_return_416() {
        let resp = get("/static/a.png", &[("range", "bytes=99-")]);
        assert_eq!(resp.status(), StatusCode::RANGE_NOT_SATISFIABLE);
        assert_eq!(resp.headers()["content-range"], "bytes */20");
        assert_eq!(body(resp).await, b"invalid range: failed to overlap\n");
        let resp = get("/static/a.png", &[("range", "items=0-5")]);
        assert_eq!(resp.status(), StatusCode::RANGE_NOT_SATISFIABLE);
        assert!(resp.headers().get("content-range").is_none());
        assert_eq!(body(resp).await, b"invalid range\n");
    }

    #[tokio::test]
    async fn multiple_ranges_are_multipart() {
        let resp = get("/static/a.png", &[("range", "bytes=0-1,4-5")]);
        assert_eq!(resp.status(), StatusCode::PARTIAL_CONTENT);
        let ct = resp.headers()["content-type"]
            .to_str()
            .expect("ct")
            .to_string();
        let boundary = ct
            .strip_prefix("multipart/byteranges; boundary=")
            .expect("boundary");
        assert_eq!(boundary.len(), 60);
        let expected = format!(
            "--{b}\r\nContent-Range: bytes 0-1/20\r\nContent-Type: image/png\r\n\r\n01\r\n--{b}\r\nContent-Range: bytes 4-5/20\r\nContent-Type: image/png\r\n\r\n45\r\n--{b}--\r\n",
            b = boundary
        );
        assert_eq!(resp.headers()["content-length"], expected.len().to_string());
        assert_eq!(body(resp).await, expected.as_bytes());
    }

    #[tokio::test]
    async fn preconditions() {
        assert_eq!(
            get("/static/a.png", &[("if-match", "\"x\"")]).status(),
            StatusCode::PRECONDITION_FAILED
        );
        assert_eq!(
            get("/static/a.png", &[("if-none-match", "*")]).status(),
            StatusCode::NOT_MODIFIED
        );
        assert_eq!(
            get("/static/a.png", &[("if-none-match", "\"x\"")]).status(),
            StatusCode::OK
        );
        let resp = get(
            "/static/a.png",
            &[("range", "bytes=0-1"), ("if-range", "\"x\"")],
        );
        assert_eq!(resp.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn redirects_and_listings() {
        let resp = get("/static/fonts", &[]);
        assert_eq!(resp.status(), StatusCode::MOVED_PERMANENTLY);
        assert_eq!(resp.headers()["location"], "fonts/");
        let resp = get("/static/a.png/", &[]);
        assert_eq!(resp.headers()["location"], "../a.png");
        let resp = get("/static/index.html", &[]);
        assert_eq!(resp.headers()["location"], "./");
        let resp = get("/static/fonts/", &[]);
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(
            body(resp).await,
            b"<!doctype html>\n<meta name=\"viewport\" content=\"width=device-width\">\n<pre>\n<a href=\"f.woff\">f.woff</a>\n</pre>\n"
        );
        assert_eq!(get("/static/nope", &[]).status(), StatusCode::NOT_FOUND);
    }
}
