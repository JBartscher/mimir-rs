//! Logging helpers matching go-kit level logging used by query-tee.

use mimir_common::logging::{LogLevel, Logger};

pub fn log(logger: &dyn Logger, level: LogLevel, kvs: &[(&str, &str)]) {
    logger.log(level, kvs);
}

pub fn init_logger(level: mimir_config::LogLevel, format: mimir_common::logging::LogFormat) {
    let min_level = match level.as_str() {
        "debug" => LogLevel::Debug,
        "warn" => LogLevel::Warn,
        "error" => LogLevel::Error,
        _ => LogLevel::Info,
    };
    let sink = mimir_common::logging::LogSink::new(format, min_level, Box::new(std::io::stderr()));
    mimir_common::logging::init_global_logger(sink);
}

pub struct PrefixLogger {
    inner: std::sync::Arc<dyn Logger>,
    prefix: Vec<(String, String)>,
}

impl PrefixLogger {
    pub fn new(inner: std::sync::Arc<dyn Logger>, prefix: Vec<(String, String)>) -> Self {
        Self { inner, prefix }
    }
}

impl Logger for PrefixLogger {
    fn log(&self, level: LogLevel, kvs: &[(&str, &str)]) {
        let mut all: Vec<(&str, &str)> = Vec::with_capacity(self.prefix.len() + kvs.len());
        for (k, v) in &self.prefix {
            all.push((k.as_str(), v.as_str()));
        }
        all.extend_from_slice(kvs);
        self.inner.log(level, &all);
    }
}
