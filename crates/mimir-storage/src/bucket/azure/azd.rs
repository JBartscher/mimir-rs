//! Ported from Azure/azure-sdk-for-go/sdk/azidentity/{azure_developer_cli_credential,developer_credential_util}.go.

use chrono::{DateTime, NaiveDateTime, Utc};
use serde::Deserialize;
use std::io::ErrorKind;
use std::time::{Duration, Instant};
use tokio::process::Command;

const NAME: &str = "AzureDeveloperCLICredential";

fn command() -> Command {
    let mut cmd = Command::new("azd");
    cmd.args([
        "auth",
        "token",
        "-o",
        "json",
        "--no-prompt",
        "--scope",
        super::AZURE_STORAGE_SCOPE,
    ]);
    cmd.kill_on_drop(true);
    cmd
}

pub(super) async fn token() -> Result<(String, Option<Instant>), String> {
    let out = tokio::time::timeout(Duration::from_secs(10), command().output())
        .await
        .map_err(|_| format!("{NAME}: context deadline exceeded"))?
        .map_err(|e| {
            if e.kind() == ErrorKind::NotFound {
                format!("{NAME}: executable not found on path")
            } else {
                format!("{NAME}: {e}")
            }
        })?;
    if !out.status.success() {
        let raw = String::from_utf8_lossy(&out.stderr);
        let msg = error_message(raw.trim_end_matches(['\r', '\n']));
        return Err(format!(
            "{NAME}: {}",
            if msg.is_empty() {
                out.status.to_string()
            } else {
                msg
            }
        ));
    }
    let (token, exp) = parse_token(&out.stdout)?;
    let ttl = (exp - Utc::now()).to_std().unwrap_or_default();
    Ok((token, Some(Instant::now() + ttl)))
}

fn error_message(msg: &str) -> String {
    let mut fallback = None;
    for line in msg.lines() {
        if let Ok(v) = serde_json::from_str::<serde_json::Value>(line) {
            if let Some(s) = v["error"].as_str().filter(|s| !s.is_empty()) {
                return s.into();
            }
            if fallback.is_none() {
                fallback = v["data"]["message"]
                    .as_str()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned);
            }
        }
    }
    fallback.unwrap_or_else(|| msg.into())
}

fn parse_token(bytes: &[u8]) -> Result<(String, DateTime<Utc>), String> {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Response {
        token: String,
        expires_on: String,
    }
    let parsed: Response = serde_json::from_slice(bytes).map_err(|e| format!("{NAME}: {e}"))?;
    let exp = NaiveDateTime::parse_from_str(&parsed.expires_on, "%Y-%m-%dT%H:%M:%S%.fZ").map_err(
        |e| {
            format!(
                "error parsing token expiration time {:?}: {e}",
                parsed.expires_on
            )
        },
    )?;
    Ok((parsed.token, exp.and_utc()))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn azd_uses_storage_scope_and_reported_expiry() {
        let cmd = command();
        assert_eq!(cmd.as_std().get_program(), "azd");
        assert_eq!(
            cmd.as_std().get_args().collect::<Vec<_>>(),
            [
                "auth",
                "token",
                "-o",
                "json",
                "--no-prompt",
                "--scope",
                "https://storage.azure.com/.default"
            ]
        );
        let (token, expires) =
            parse_token(br#"{"token":"abc","expiresOn":"2030-01-01T00:00:00Z"}"#).unwrap();
        assert_eq!(token, "abc");
        assert_eq!(expires.timestamp(), 1893456000);
        assert!(parse_token(br#"{"token":"abc","expiresOn":"invalid"}"#).is_err());
        assert_eq!(
            error_message("{\"data\":{\"message\":\"old\"}}\n{\"error\":\"sign in first\"}"),
            "sign in first"
        );
    }
}
