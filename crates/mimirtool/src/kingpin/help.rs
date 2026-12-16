//! Usage, `--help-long` and `--help-man` output.
//!
//! kingpin renders DefaultUsageTemplate / LongHelpTemplate / ManPageTemplate
//! (github.com/alecthomas/kingpin/v2/templates.go) for the parse context. The rendered texts
//! for every command path of mimirtool are generated from the upstream binary into
//! `generated/help.json` (scripts/mimirtool-kingpin/gen.py); remote-read's time.Now()
//! defaults are filled in at runtime.

use std::collections::BTreeMap;
use std::sync::LazyLock;

use serde::Deserialize;

use super::model::fill_now;

#[derive(Deserialize)]
struct Texts {
    help: String,
    help_long_prefix: String,
}

#[derive(Deserialize)]
struct HelpData {
    commands: BTreeMap<String, Texts>,
    commands_long: String,
    man: String,
}

static DATA: LazyLock<HelpData> = LazyLock::new(|| {
    serde_json::from_str(include_str!("generated/help.json")).expect("generated kingpin help")
});

fn texts(path: &str) -> &'static Texts {
    DATA.commands
        .get(path)
        .or_else(|| DATA.commands.get(""))
        .expect("root usage")
}

/// `UsageForContext` (DefaultUsageTemplate) for the selected command path (`""` = app).
pub fn usage(path: &str) -> String {
    fill_now(&texts(path).help)
}

/// `--help-long` (LongHelpTemplate) for the selected command path.
pub fn help_long(path: &str) -> String {
    fill_now(&format!(
        "{}{}",
        texts(path).help_long_prefix,
        DATA.commands_long
    ))
}

/// `--help-man` (ManPageTemplate).
pub fn man() -> String {
    fill_now(&DATA.man)
}
