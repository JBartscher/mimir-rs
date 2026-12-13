//! Ported from github.com/grafana/mimir/pkg/mimirtool/version/version.go.

pub const GITHUB_RELEASE_PREFIX: &str = "mimir-";
pub const ERR_UNABLE_TO_RETRIEVE_LATEST_VERSION: &str =
    "unable to fetch the latest version from GitHub";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LatestRelease {
    pub tag_name: String,
    pub html_url: String,
}

pub fn version() -> &'static str {
    option_env!("MIMIR_VERSION").unwrap_or("unknown")
}

pub fn branch() -> &'static str {
    option_env!("MIMIR_BRANCH").unwrap_or("unknown")
}

pub fn revision() -> &'static str {
    option_env!("MIMIR_REVISION").unwrap_or("unknown")
}

pub fn info() -> String {
    format!(
        "(version={}, branch={}, revision={})",
        version(),
        branch(),
        revision()
    )
}

pub fn print() -> String {
    format!(
        "Mimirtool, version {} (branch: {}, revision: {})\n  go version:       {}\n  platform:         {}/{}",
        version(),
        branch(),
        revision(),
        mimir_config::flags::go_version_str(),
        std::env::consts::OS,
        match std::env::consts::ARCH {
            "x86_64" => "amd64",
            "aarch64" => "arm64",
            "x86" => "386",
            "powerpc64" => "ppc64",
            "loongarch64" => "loong64",
            other => other,
        }
    )
}

pub fn parse_latest_release(body: &[u8]) -> Result<LatestRelease, String> {
    #[derive(serde::Deserialize)]
    struct Release {
        #[serde(default)]
        tag_name: Option<String>,
        #[serde(default)]
        html_url: Option<String>,
    }
    let release = serde_json::Deserializer::from_slice(body)
        .into_iter::<Release>()
        .next()
        .and_then(Result::ok)
        .ok_or_else(|| ERR_UNABLE_TO_RETRIEVE_LATEST_VERSION.to_string())?;
    Ok(LatestRelease {
        tag_name: release.tag_name.unwrap_or_default(),
        html_url: release.html_url.unwrap_or_default(),
    })
}

pub fn latest_version_message(current_version: &str, release: &LatestRelease) -> String {
    let latest = release
        .tag_name
        .strip_prefix(GITHUB_RELEASE_PREFIX)
        .unwrap_or(&release.tag_name);
    let current = current_version
        .strip_prefix(GITHUB_RELEASE_PREFIX)
        .unwrap_or(current_version);
    if !latest.is_empty() && latest != current {
        format!(
            "A newer version of mimirtool is available, please update to {latest} {}",
            release.html_url
        )
    } else {
        "You are on the latest version".to_string()
    }
}

pub fn check_latest(
    version: &str,
    request: impl FnOnce() -> Result<LatestRelease, String>,
) -> String {
    let mut out = String::new();
    if !version.is_empty() {
        match request() {
            Ok(release) => out.push_str(&latest_version_message(version, &release)),
            Err(err) => out.push_str(&err),
        }
    }
    out
}
