//! Parsed command line handed to every mimirtool command action.
//!
//! Ported from github.com/alecthomas/kingpin/v2 (`ParseContext` after `Application.Parse`):
//! flag and argument values already carry their CLI value, else their `.Envar()` value, else
//! their `.Default()`, and have been type-checked against the upstream model.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Context {
    /// Selected command path, e.g. `["rules", "sync"]`.
    pub command: Vec<String>,
    flags: BTreeMap<String, Vec<String>>,
    explicit: BTreeSet<String>,
    args: BTreeMap<String, Vec<String>>,
    arg_order: Vec<String>,
}

impl Context {
    pub fn new(command: Vec<String>) -> Self {
        Self {
            command,
            ..Self::default()
        }
    }

    /// Test/builder helper: `ctx.with_flag("address", "http://x")` (repeat for cumulative flags).
    pub fn with_flag(mut self, name: &str, value: &str) -> Self {
        self.set_flag(name, value, true);
        self
    }

    pub fn with_arg(mut self, name: &str, value: &str) -> Self {
        self.push_arg(name, value);
        self
    }

    pub fn set_flag(&mut self, name: &str, value: &str, explicit: bool) {
        self.flags
            .entry(name.to_string())
            .or_default()
            .push(value.to_string());
        if explicit {
            self.explicit.insert(name.to_string());
        }
    }

    pub fn reset_flag(&mut self, name: &str) {
        self.flags.remove(name);
    }

    pub fn push_arg(&mut self, name: &str, value: &str) {
        if !self.args.contains_key(name) {
            self.arg_order.push(name.to_string());
        }
        self.args
            .entry(name.to_string())
            .or_default()
            .push(value.to_string());
    }

    /// `"rules sync"`.
    pub fn command_path(&self) -> String {
        self.command.join(" ")
    }

    /// Last value of a flag (CLI > envar > default), `""` when unset.
    pub fn flag(&self, name: &str) -> &str {
        self.flags
            .get(name)
            .and_then(|v| v.last())
            .map(String::as_str)
            .unwrap_or("")
    }

    /// All values of a cumulative flag (`Strings()`, `StringMap`, …).
    pub fn flags(&self, name: &str) -> &[String] {
        self.flags.get(name).map(Vec::as_slice).unwrap_or(&[])
    }

    /// True when the flag has any value (CLI, envar or non-empty default).
    pub fn has(&self, name: &str) -> bool {
        self.flags.get(name).is_some_and(|v| !v.is_empty())
    }

    /// True when the flag was given on the command line or through its envar.
    pub fn is_explicit(&self, name: &str) -> bool {
        self.explicit.contains(name)
    }

    pub fn bool(&self, name: &str) -> bool {
        matches!(self.flag(name), "true" | "1" | "t" | "T" | "TRUE" | "True")
    }

    pub fn int(&self, name: &str) -> i64 {
        self.flag(name).parse().unwrap_or(0)
    }

    pub fn float(&self, name: &str) -> f64 {
        self.flag(name).parse().unwrap_or(0.0)
    }

    /// Go `time.ParseDuration` of the flag value (already validated by the parser).
    pub fn duration(&self, name: &str) -> Duration {
        let v = self.flag(name);
        if v.is_empty() {
            return Duration::ZERO;
        }
        mimir_config::parse_go_duration(v)
            .map(|ns| Duration::from_nanos(ns.max(0) as u64))
            .unwrap_or(Duration::ZERO)
    }

    /// Signed nanoseconds of a duration flag (negative durations are valid in Go).
    pub fn duration_nanos(&self, name: &str) -> i64 {
        mimir_config::parse_go_duration(self.flag(name)).unwrap_or(0)
    }

    /// First value of a positional argument, `""` when absent.
    pub fn arg(&self, name: &str) -> &str {
        self.args
            .get(name)
            .and_then(|v| v.first())
            .map(String::as_str)
            .unwrap_or("")
    }

    /// All values of a cumulative positional argument (`<files>...`).
    pub fn args(&self, name: &str) -> &[String] {
        self.args.get(name).map(Vec::as_slice).unwrap_or(&[])
    }

    pub fn flag_names(&self) -> impl Iterator<Item = &str> {
        self.flags.keys().map(String::as_str)
    }

    /// Argument names in command-line declaration order.
    pub fn arg_names(&self) -> impl Iterator<Item = &str> {
        self.arg_order.iter().map(String::as_str)
    }
}
