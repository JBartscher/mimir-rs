//! Ported from github.com/grafana/mimir/pkg/mimirtool/rules/parser.go.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::rules::rwrulefmt::{RuleGroup, MIMIR_BACKEND};

pub const ERR_FILE_READ_ERROR: &str = "file read error";
pub const ERR_INVALID_BACKEND: &str = "invalid backend type";

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct RuleNamespace {
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub namespace: String,
    #[serde(skip)]
    pub filepath: String,
    #[serde(default)]
    pub groups: Vec<RuleGroup>,
}

pub fn parse_files(
    backend: &str,
    files: &[String],
) -> Result<BTreeMap<String, RuleNamespace>, String> {
    parse_files_with_logger(
        backend,
        files,
        &crate::log::Logger::new("info").unwrap_or_default(),
    )
}

pub fn parse_files_with_logger(
    backend: &str,
    files: &[String],
    logger: &crate::log::Logger,
) -> Result<BTreeMap<String, RuleNamespace>, String> {
    parse_files_with_parser_and_logger(
        backend,
        files,
        &crate::util::create_promql_parser(false),
        logger,
    )
}

pub fn parse_files_with_parser(
    backend: &str,
    files: &[String],
    parser: &mimir_promql::PromQLParser,
) -> Result<BTreeMap<String, RuleNamespace>, String> {
    parse_files_with_parser_and_logger(
        backend,
        files,
        parser,
        &crate::log::Logger::new("info").unwrap_or_default(),
    )
}

pub fn parse_files_with_parser_and_logger(
    backend: &str,
    files: &[String],
    parser: &mimir_promql::PromQLParser,
    logger: &crate::log::Logger,
) -> Result<BTreeMap<String, RuleNamespace>, String> {
    if backend != MIMIR_BACKEND {
        return Err(ERR_INVALID_BACKEND.to_string());
    }
    let mut rule_set = BTreeMap::new();
    for file in files {
        let parsed = match load_file(file) {
            Ok(content) => parse_bytes_with_parser(&content, parser),
            Err(err) => {
                log_error(
                    logger,
                    "unable to load rules file",
                    &[("file", file.clone()), ("err", err)],
                );
                Err(ERR_FILE_READ_ERROR.to_string())
            }
        };
        let namespaces = match parsed {
            Ok(namespaces) => namespaces,
            Err(err) => {
                log_error(
                    logger,
                    "unable to parse rules file",
                    &[("file", file.clone()), ("err", err)],
                );
                return Err(ERR_FILE_READ_ERROR.to_string());
            }
        };
        for mut namespace in namespaces {
            namespace.filepath = file.clone();
            if namespace.namespace.is_empty() {
                let base = std::path::Path::new(file)
                    .file_name()
                    .and_then(|name| name.to_str())
                    .unwrap_or(file);
                let stem = base.rsplit_once('.').map(|pair| pair.0).unwrap_or(base);
                namespace.namespace = stem.to_string();
            }
            if rule_set.contains_key(&namespace.namespace) {
                log_error(
                    logger,
                    "repeated namespace attempted to be loaded",
                    &[
                        ("namespace", namespace.namespace.clone()),
                        ("file", file.clone()),
                    ],
                );
                return Err(ERR_FILE_READ_ERROR.to_string());
            }
            rule_set.insert(namespace.namespace.clone(), namespace);
        }
    }
    Ok(rule_set)
}

fn go_io_error(op: &str, path: &str, err: &std::io::Error) -> String {
    let text = err.to_string();
    let text = match text.rfind(" (os error ") {
        Some(at) => text[..at].to_string(),
        None => text,
    };
    let mut chars = text.chars();
    let text = match chars.next() {
        Some(first) => first.to_lowercase().chain(chars).collect(),
        None => text,
    };
    format!("{op} {path}: {text}")
}

/// parser.go loadFile.
fn load_file(file: &str) -> Result<Vec<u8>, String> {
    use std::io::Read;
    let mut handle = std::fs::File::open(file).map_err(|err| go_io_error("open", file, &err))?;
    let mut content = Vec::new();
    handle
        .read_to_end(&mut content)
        .map_err(|err| go_io_error("read", file, &err))?;
    Ok(content)
}

pub fn parse(file: &str) -> Result<Vec<RuleNamespace>, String> {
    parse_with_parser(file, &crate::util::create_promql_parser(false))
}

pub fn parse_with_parser(
    file: &str,
    parser: &mimir_promql::PromQLParser,
) -> Result<Vec<RuleNamespace>, String> {
    let content = load_file(file).map_err(|_| ERR_FILE_READ_ERROR.to_string())?;
    parse_bytes_with_parser(&content, parser)
}

pub fn parse_bytes(content: &[u8]) -> Result<Vec<RuleNamespace>, String> {
    parse_bytes_with_parser(content, &crate::util::create_promql_parser(false))
}

/// parser.go ParseBytes: decode every document, then validate each against its yaml.v3 nodes.
pub fn parse_bytes_with_parser(
    content: &[u8],
    parser: &mimir_promql::PromQLParser,
) -> Result<Vec<RuleNamespace>, String> {
    let documents = crate::rules::rulefmt::parse_documents(content).ok();
    if let Some(documents) = &documents {
        if let Some(err) = documents.iter().find_map(|doc| doc.first_duration_error()) {
            return Err(err);
        }
    }
    crate::rules::strict::validate_known_fields(content)?;
    let mut namespaces = Vec::new();
    for document in serde_yaml::Deserializer::from_slice(content) {
        let namespace = RuleNamespace::deserialize(document).map_err(|err| err.to_string())?;
        namespaces.push(namespace);
    }
    for (index, namespace) in namespaces.iter().enumerate() {
        let group_nodes = documents
            .as_ref()
            .and_then(|documents| documents.get(index))
            .map(|document| document.group_nodes())
            .unwrap_or_default();
        let errs = crate::rules::rulefmt::validate_namespace(namespace, &group_nodes, parser);
        if let Some(err) = errs.into_iter().next() {
            return Err(err);
        }
    }
    Ok(namespaces)
}

pub fn validate_namespace(namespace: &RuleNamespace) -> Result<(), String> {
    validate_namespace_with_parser(namespace, &crate::util::create_promql_parser(false))
}

/// RuleNamespace.Validate without source positions (every rule node is the zero node).
pub fn validate_namespace_with_parser(
    namespace: &RuleNamespace,
    parser: &mimir_promql::PromQLParser,
) -> Result<(), String> {
    match crate::rules::rulefmt::validate_namespace(namespace, &[], parser)
        .into_iter()
        .next()
    {
        Some(err) => Err(err),
        None => Ok(()),
    }
}

fn log_error(logger: &crate::log::Logger, msg: &str, fields: &[(&str, String)]) {
    if logger.enabled() {
        logger.error(msg, fields);
    } else {
        crate::backfill::verify::run::log_error(msg, fields);
    }
}
