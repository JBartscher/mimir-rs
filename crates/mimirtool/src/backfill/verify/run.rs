//! Ported from github.com/grafana/mimir/pkg/mimirtool/backfill/verify/verify.go.

use crate::backfill::verify::batch::BatchVerifier;
use crate::backfill::verify::report::Report;
use crate::backfill::verify::types::{read_meta_from_dir, BlockRef};
use crate::backfill::verify::verifiers::{BlockVerifier, MetaCheckVerifier};
use crate::log::Level;

pub struct Verifier {
    block_checks: Vec<Box<dyn BlockVerifier>>,
    batch_checks: Vec<Box<dyn BatchVerifier>>,
    fail_fast: bool,
    concurrency: usize,
}

impl Default for Verifier {
    fn default() -> Self {
        Self {
            block_checks: Vec::new(),
            batch_checks: Vec::new(),
            fail_fast: true,
            concurrency: 0,
        }
    }
}

impl Verifier {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_block_check(mut self, check: Box<dyn BlockVerifier>) -> Self {
        self.block_checks.push(check);
        self
    }

    pub fn with_batch_check(mut self, check: Box<dyn BatchVerifier>) -> Self {
        self.batch_checks.push(check);
        self
    }

    pub fn with_fail_fast(mut self, fail_fast: bool) -> Self {
        self.fail_fast = fail_fast;
        self
    }

    pub fn with_concurrency(mut self, concurrency: usize) -> Self {
        self.concurrency = concurrency;
        self
    }

    pub fn run(&self, block_dirs: &[String]) -> Report {
        self.run_with_logger(block_dirs, &VerifyLogger::new("info"))
    }

    pub fn run_with_logger(&self, block_dirs: &[String], logger: &VerifyLogger) -> Report {
        let report = std::sync::Mutex::new(Report::new(block_dirs.len()));
        let refs = std::sync::Mutex::new(Vec::new());
        let aborted = std::sync::atomic::AtomicBool::new(false);
        let limit = if self.concurrency > 0 {
            self.concurrency
        } else {
            std::thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(1)
                .min(4)
        };
        let semaphore = std::sync::Arc::new(tokio::sync::Semaphore::new(limit.max(1)));
        std::thread::scope(|scope| {
            let mut handles = Vec::new();
            for dir in block_dirs {
                if self.fail_fast && aborted.load(std::sync::atomic::Ordering::SeqCst) {
                    break;
                }
                let dir = dir.clone();
                let logger = logger.clone();
                let semaphore = std::sync::Arc::clone(&semaphore);
                let aborted = &aborted;
                let refs = &refs;
                let report = &report;
                let block_checks = &self.block_checks;
                let fail_fast = self.fail_fast;
                handles.push(scope.spawn(move || {
                    let _permit = semaphore.blocking_acquire();
                    if aborted.load(std::sync::atomic::Ordering::SeqCst) {
                        return;
                    }
                    match read_meta_from_dir(&dir) {
                        Ok(meta) => {
                            log_prefixed_logger(
                                &logger,
                                "info",
                                &[("block", meta.ulid.clone())],
                                "verifying block",
                                &[],
                            );
                            refs.lock()
                                .unwrap()
                                .push(BlockRef::new(dir.clone(), meta.clone()));
                            for check in block_checks {
                                if aborted.load(std::sync::atomic::Ordering::SeqCst) {
                                    return;
                                }
                                if let Err(err) = check.verify(&dir, &meta) {
                                    let shard =
                                        crate::backfill::verify::shard::parse_block_shard(&meta).id;
                                    let mut prefix = vec![("block", meta.ulid.clone())];
                                    if !shard.is_empty() {
                                        prefix.push(("shard", shard.clone()));
                                    }
                                    report.lock().unwrap().add(
                                        &meta.ulid,
                                        &check.name(),
                                        &dir,
                                        &shard,
                                        err,
                                    );
                                    if fail_fast {
                                        aborted.store(true, std::sync::atomic::Ordering::SeqCst);
                                        return;
                                    }
                                }
                            }
                        }
                        Err(err) => {
                            let message = format!("failed to read meta.json: {err}");
                            let _ = message;
                            report.lock().unwrap().add("", "meta", &dir, "", message);
                            if fail_fast {
                                aborted.store(true, std::sync::atomic::Ordering::SeqCst);
                            }
                        }
                    }
                }));
            }
            for handle in handles {
                let _ = handle.join();
            }
        });
        let refs = refs.into_inner().unwrap_or_default();
        let mut report = report.into_inner().unwrap_or_else(|e| e.into_inner());
        let aborted = aborted.load(std::sync::atomic::Ordering::SeqCst);
        if !aborted || !self.fail_fast {
            for check in &self.batch_checks {
                log_prefixed_logger(
                    logger,
                    "info",
                    &[("check", check.name())],
                    "running batch check",
                    &[],
                );
                if let Err(err) = check.verify(&refs, &mut report) {
                    report.add("", &check.name(), "", "", err);
                    if self.fail_fast {
                        break;
                    }
                }
            }
        } else if !self.batch_checks.is_empty() {
            logger.info(
                "skipping batch checks",
                &[
                    ("reason", "per-block fail-fast".to_string()),
                    ("batch_check_count", self.batch_checks.len().to_string()),
                ],
            );
        }
        let (total, failed_blocks, failures) = report.summary();
        let outcome = if self.fail_fast && report.has_failures() {
            "aborted"
        } else {
            "all_checked"
        };
        logger.info(
            "verification complete",
            &[
                ("total_blocks", total.to_string()),
                ("failed_blocks", failed_blocks.to_string()),
                ("failures", failures.to_string()),
                ("outcome", outcome.to_string()),
            ],
        );
        report
    }
}

pub fn default_block_checks() -> Vec<Box<dyn BlockVerifier>> {
    vec![
        Box::new(MetaCheckVerifier::new()),
        Box::new(crate::backfill::verify::verifiers::SingleUTCDayVerifier::new()),
        Box::new(crate::backfill::verify::verifiers::WellFormedVerifier::new(
            true,
        )),
    ]
}
pub(crate) fn log_error(msg: &str, fields: &[(&str, String)]) {
    log_line("error", msg, fields);
}

pub(crate) fn log_line(level: &str, msg: &str, fields: &[(&str, String)]) {
    log_prefixed(level, &[], msg, fields);
}

pub(crate) fn log_prefixed(
    level: &str,
    prefix: &[(&str, String)],
    msg: &str,
    fields: &[(&str, String)],
) {
    let mut line = format!(
        "ts={} level={} ",
        chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Nanos, true),
        level
    );
    for (key, value) in prefix {
        line.push_str(key);
        line.push('=');
        line.push_str(&logfmt(value));
        line.push(' ');
    }
    line.push_str("msg=");
    line.push_str(&logfmt(msg));
    for (key, value) in fields {
        line.push(' ');
        line.push_str(key);
        line.push('=');
        line.push_str(&logfmt(value));
    }
    eprintln!("{line}");
}

fn logfmt(value: &str) -> String {
    if value
        .bytes()
        .any(|byte| byte.is_ascii_whitespace() || byte == b'=' || byte == b'"')
    {
        format!("\"{}\"", value.replace('\\', "\\\\").replace('"', "\\\""))
    } else {
        value.to_string()
    }
}

#[derive(Clone)]
pub struct VerifyLogger {
    level: Level,
    enabled: bool,
}

impl VerifyLogger {
    pub(crate) fn new(level: &str) -> Self {
        match Level::parse(level) {
            Some(level) => Self {
                level,
                enabled: true,
            },
            None => Self {
                level: Level::Info,
                enabled: false,
            },
        }
    }

    pub(crate) fn log(&self, level: Level, entries: &[(&str, String)]) {
        if !self.enabled || level < self.level {
            return;
        }
        let ts = mimir_common::logging::format_rfc3339_nano_utc(std::time::SystemTime::now());
        let level_str = match level {
            Level::Debug => "debug",
            Level::Info => "info",
            Level::Warn => "warn",
            Level::Error => "error",
        };
        let mut kvs: Vec<(&str, &str)> = vec![("ts", &ts), ("level", level_str)];
        kvs.extend(entries.iter().map(|(k, v)| (*k, v.as_str())));
        eprintln!(
            "{}",
            mimir_common::logging::format_logfmt_line(&kvs).trim_end_matches('\n')
        );
    }

    pub(crate) fn level_enabled(&self) -> (Level, bool) {
        (self.level, self.enabled)
    }

    pub(crate) fn info(&self, msg: &str, fields: &[(&str, String)]) {
        let mut entries = vec![("msg", msg.to_string())];
        entries.extend(fields.iter().cloned());
        self.log(Level::Info, &entries);
    }

    pub(crate) fn error(&self, msg: &str, fields: &[(&str, String)]) {
        let mut entries = vec![("msg", msg.to_string())];
        entries.extend(fields.iter().cloned());
        self.log(Level::Error, &entries);
    }

    /// `level.X(log.With(logger, prefix...)).Log("msg", msg, fields...)`.
    pub(crate) fn with_prefix(
        &self,
        level: Level,
        prefix: &[(&str, String)],
        msg: &str,
        fields: &[(&str, String)],
    ) {
        let mut entries = prefix.to_vec();
        entries.push(("msg", msg.to_string()));
        entries.extend(fields.iter().cloned());
        self.log(level, &entries);
    }

    pub(crate) fn error_prefixed(
        &self,
        prefix: &[(&str, String)],
        fields: &[(&str, String)],
        msg: &str,
    ) {
        let mut entries = prefix.to_vec();
        entries.extend(fields.iter().cloned());
        entries.push(("msg", msg.to_string()));
        self.log(Level::Error, &entries);
    }
}

fn log_prefixed_logger(
    logger: &VerifyLogger,
    level: &str,
    prefix: &[(&str, String)],
    msg: &str,
    fields: &[(&str, String)],
) {
    let mut entries = prefix.to_vec();
    entries.push(("msg", msg.to_string()));
    entries.extend(fields.iter().cloned());
    let level = match level {
        "error" => Level::Error,
        "warn" => Level::Warn,
        "debug" => Level::Debug,
        _ => Level::Info,
    };
    logger.log(level, &entries);
}
