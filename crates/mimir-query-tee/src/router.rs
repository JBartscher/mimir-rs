//! Ported from github.com/gorilla/mux (mux.go, route.go, regexp.go) as used by
//! github.com/grafana/dskit/server/server.go and dskit/middleware/route_injector.go

use crate::config::Route;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Handler {
    Health,
    Ready,
    Pprof,
    Registered(usize),
    Passthrough,
}

#[derive(Debug, Clone)]
enum Segment {
    Literal(String),
    Variable,
}

#[derive(Debug, Clone)]
enum PathMatcher {
    Template(Vec<Segment>),
    Prefix(String),
}

#[derive(Debug, Clone)]
pub struct RouteEntry {
    pub handler: Handler,
    pub template: String,
    matcher: PathMatcher,
    methods: Vec<String>,
}

impl RouteEntry {
    fn path_matches(&self, path: &str) -> bool {
        match &self.matcher {
            PathMatcher::Prefix(prefix) => path.starts_with(prefix.as_str()),
            PathMatcher::Template(segments) => {
                let parts: Vec<&str> = path.split('/').collect();
                if parts.len() != segments.len() {
                    return false;
                }
                segments
                    .iter()
                    .zip(parts)
                    .all(|(segment, part)| match segment {
                        Segment::Literal(literal) => literal == part,
                        Segment::Variable => !part.is_empty(),
                    })
            }
        }
    }

    fn method_matches(&self, method: &str) -> bool {
        self.methods.is_empty() || self.methods.iter().any(|m| m == method)
    }
}

pub enum Dispatch<'a> {
    Matched(&'a RouteEntry),
    MethodNotAllowed,
    NotFound,
}

pub struct ServerRouter {
    entries: Vec<RouteEntry>,
}

impl ServerRouter {
    pub fn new(
        path_prefix: &str,
        routes: &[Route],
        passthrough_non_registered_routes: bool,
    ) -> Result<Self, String> {
        if !path_prefix.is_empty() && !path_prefix.starts_with('/') {
            return Err(format!(
                "mux: path must start with a slash, got {path_prefix:?}"
            ));
        }
        let base = path_prefix.trim_end_matches('/');
        let template = |tpl: &str| format!("{base}{tpl}");
        let mut entries = Vec::new();
        let mut path_entry = |handler: Handler, tpl: &str, methods: Vec<String>| {
            let template = template(tpl);
            entries.push(RouteEntry {
                handler,
                matcher: PathMatcher::Template(parse_template(&template)),
                template,
                methods,
            });
        };
        path_entry(Handler::Health, "/", vec!["GET".to_string()]);
        path_entry(Handler::Ready, "/ready", vec!["GET".to_string()]);
        let pprof = template("/debug/pprof");
        entries.push(RouteEntry {
            handler: Handler::Pprof,
            matcher: PathMatcher::Prefix(pprof.clone()),
            template: pprof,
            methods: Vec::new(),
        });
        for (index, route) in routes.iter().enumerate() {
            let template = template(&route.path);
            entries.push(RouteEntry {
                handler: Handler::Registered(index),
                matcher: PathMatcher::Template(parse_template(&template)),
                template,
                methods: route.methods.clone(),
            });
        }
        if passthrough_non_registered_routes {
            let root = template("/");
            entries.push(RouteEntry {
                handler: Handler::Passthrough,
                matcher: PathMatcher::Prefix(root.clone()),
                template: root,
                methods: Vec::new(),
            });
        }
        Ok(Self { entries })
    }

    pub fn dispatch(&self, method: &str, path: &str) -> Dispatch<'_> {
        let mut method_mismatch = false;
        for entry in &self.entries {
            if !entry.path_matches(path) {
                continue;
            }
            if entry.method_matches(method) {
                return Dispatch::Matched(entry);
            }
            method_mismatch = true;
        }
        if method_mismatch {
            Dispatch::MethodNotAllowed
        } else {
            Dispatch::NotFound
        }
    }
}

fn parse_template(template: &str) -> Vec<Segment> {
    template
        .split('/')
        .map(|segment| {
            if segment.starts_with('{') && segment.ends_with('}') {
                Segment::Variable
            } else {
                Segment::Literal(segment.to_string())
            }
        })
        .collect()
}

pub fn clean_path(p: &str) -> String {
    if p.is_empty() {
        return "/".to_string();
    }
    let rooted = if p.starts_with('/') {
        p.to_string()
    } else {
        format!("/{p}")
    };
    let mut stack: Vec<&str> = Vec::new();
    for segment in rooted.split('/') {
        match segment {
            "" | "." => {}
            ".." => {
                stack.pop();
            }
            other => stack.push(other),
        }
    }
    let cleaned = format!("/{}", stack.join("/"));
    if rooted.ends_with('/') && cleaned != "/" {
        format!("{cleaned}/")
    } else {
        cleaned
    }
}

pub fn make_label_value(path: &str) -> String {
    let mut out = String::new();
    let mut in_invalid = false;
    for ch in path.chars() {
        if ch.is_ascii_alphanumeric() {
            out.push(ch);
            in_invalid = false;
        } else if !in_invalid {
            out.push('_');
            in_invalid = true;
        }
    }
    let trimmed = out.trim_matches('_').to_ascii_lowercase();
    if trimmed.is_empty() {
        "root".to_string()
    } else {
        trimmed
    }
}

pub fn go_escaped_path(path: &str) -> String {
    let mut out = String::with_capacity(path.len());
    for b in path.bytes() {
        match b {
            b'A'..=b'Z'
            | b'a'..=b'z'
            | b'0'..=b'9'
            | b'-'
            | b'_'
            | b'.'
            | b'~'
            | b'$'
            | b'&'
            | b'+'
            | b','
            | b'/'
            | b':'
            | b';'
            | b'='
            | b'@' => out.push(b as char),
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}
