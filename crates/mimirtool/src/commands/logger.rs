//! Ported from github.com/grafana/mimir/pkg/mimirtool/commands/logger.go.

use crate::log::Logger;

pub struct LoggerConfig {
    pub level: String,
    pub logger: Logger,
}

impl Default for LoggerConfig {
    fn default() -> Self {
        Self {
            level: "info".to_string(),
            logger: Logger::default(),
        }
    }
}

impl LoggerConfig {
    pub fn logger(&mut self) -> &Logger {
        if self.logger.enabled() {
            return &self.logger;
        }
        let level = if self.level.is_empty() {
            "info"
        } else {
            &self.level
        };
        self.logger = Logger::new(level).unwrap_or_default();
        &self.logger
    }

    pub fn register_log_level(&mut self) -> anyhow::Result<()> {
        validate_level(&self.level)?;
        let logger = Logger::new(&self.level).map_err(|err| anyhow::anyhow!(err))?;
        logger.info(&format!("log level set to {}", self.level), &[]);
        self.logger = logger;
        Ok(())
    }
}

pub fn validate_level(level: &str) -> anyhow::Result<()> {
    match level {
        "debug" | "info" | "warn" | "error" => Ok(()),
        _ => Err(anyhow::anyhow!(
            "log level {level} is not valid: unrecognized log level {level:?}"
        )),
    }
}

pub fn logger_for(level: &str) -> Logger {
    Logger::new(level).unwrap_or_default()
}
