//! mimirtool's kingpin application model, generated from upstream Go.
//!
//! Ported from github.com/alecthomas/kingpin/v2/model.go; the data is
//! `generated/model.json` (scripts/mimirtool-kingpin/gen.py dumps `Application.Model()` of
//! github.com/grafana/mimir/cmd/mimirtool/main.go).

use std::sync::LazyLock;

use serde::Deserialize;

#[derive(Debug, Deserialize)]
pub struct Cmd {
    pub name: String,
    #[serde(default)]
    pub aliases: Vec<String>,
    #[serde(default)]
    pub help: String,
    #[serde(default)]
    pub hidden: bool,
    #[serde(default)]
    pub default: bool,
    #[serde(default)]
    pub flags: Vec<Flag>,
    #[serde(default)]
    pub args: Vec<Arg>,
    #[serde(default)]
    pub commands: Vec<Cmd>,
}

#[derive(Debug, Deserialize)]
pub struct Flag {
    pub name: String,
    #[serde(default)]
    pub short: Option<String>,
    #[serde(default)]
    pub default: Vec<String>,
    #[serde(default)]
    pub envar: Option<String>,
    #[serde(default)]
    pub required: bool,
    #[serde(default)]
    pub bool: bool,
    #[serde(default)]
    pub cumulative: bool,
    #[serde(rename = "type")]
    pub ty: String,
    #[serde(default, rename = "enum")]
    pub enum_options: Vec<String>,
    #[serde(default)]
    pub stat: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct Arg {
    pub name: String,
    #[serde(default)]
    pub default: Vec<String>,
    #[serde(default)]
    pub envar: Option<String>,
    #[serde(default)]
    pub required: bool,
    #[serde(default)]
    pub cumulative: bool,
    #[serde(rename = "type")]
    pub ty: String,
    #[serde(default, rename = "enum")]
    pub enum_options: Vec<String>,
    #[serde(default)]
    pub stat: Option<String>,
}

/// `time.Now().Format(time.RFC3339)` and one hour earlier, taken once like Go's flag registration.
pub static NOW: LazyLock<(String, String)> = LazyLock::new(|| {
    let now = chrono::Local::now();
    let fmt = |t: chrono::DateTime<chrono::Local>| {
        if t.offset().local_minus_utc() == 0 {
            t.format("%Y-%m-%dT%H:%M:%SZ").to_string()
        } else {
            t.format("%Y-%m-%dT%H:%M:%S%:z").to_string()
        }
    };
    (fmt(now), fmt(now - chrono::Duration::hours(1)))
});

pub fn fill_now(s: &str) -> String {
    if !s.contains("{{NOW") && !s.contains("{{NUM_CPU") {
        return s.to_string();
    }
    let mut out = s.replace("{{NOW-1H}}", &NOW.1).replace("{{NOW}}", &NOW.0);
    if out.contains("{{NUM_CPU") {
        let cpus = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(1)
            .to_string();
        let pad = " ".repeat(15usize.saturating_sub(cpus.len()).max(2));
        out = out
            .replace("{{NUM_CPU_PAD}}", &format!("{cpus}{pad}"))
            .replace("{{NUM_CPU}}", &cpus);
    }
    out
}

pub static APP: LazyLock<Cmd> = LazyLock::new(|| {
    let mut app: Cmd = serde_json::from_str(include_str!("generated/model.json"))
        .expect("generated kingpin model");
    fill_defaults(&mut app);
    app
});

fn fill_defaults(cmd: &mut Cmd) {
    for f in &mut cmd.flags {
        for d in &mut f.default {
            *d = fill_now(d);
        }
    }
    for c in &mut cmd.commands {
        fill_defaults(c);
    }
}

impl Cmd {
    /// `cmdGroup.commands[name]` (names and aliases).
    pub fn command(&self, name: &str) -> Option<&Cmd> {
        self.commands
            .iter()
            .find(|c| c.name == name || c.aliases.iter().any(|a| a == name))
    }

    pub fn default_subcommand(&self) -> Option<&Cmd> {
        self.commands.iter().find(|c| c.default)
    }
}
