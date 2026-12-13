//! Ported from github.com/grafana/mimir/pkg/mimirtool/minisdk/client.go.

use crate::minisdk::board::Board;

pub const ORG_ID_HEADER: &str = "X-Scope-OrgID";

#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct FoundBoard {
    #[serde(default)]
    pub uid: String,
    #[serde(default)]
    pub title: String,
    #[serde(default, rename = "folderTitle")]
    pub folder_title: String,
}

#[derive(Clone, Debug)]
pub struct Client {
    pub address: String,
    pub api_key: String,
    pub basic_auth_user: String,
    pub basic_auth_password: String,
}

impl Client {
    pub fn new(
        address: String,
        api_key: String,
        user: String,
        password: String,
    ) -> Result<Self, String> {
        if !api_key.is_empty() && (!user.is_empty() || !password.is_empty()) {
            return Err("only one authentication method may be configured".to_string());
        }
        Ok(Self {
            address,
            api_key,
            basic_auth_user: user,
            basic_auth_password: password,
        })
    }

    fn request(&self, path: &str) -> Result<reqwest::blocking::Response, String> {
        let url = format!("{}{}", self.address.trim_end_matches('/'), path);
        let mut request = reqwest::blocking::Client::new()
            .get(url)
            .header("Accept", "application/json")
            .header("Content-Type", "application/json")
            .header("User-Agent", crate::client::client::user_agent());
        if !self.api_key.is_empty() {
            request = request.header("Authorization", format!("Bearer {}", self.api_key));
        } else if !self.basic_auth_user.is_empty() {
            request = request.basic_auth(&self.basic_auth_user, Some(&self.basic_auth_password));
        }
        request.send().map_err(|err| err.to_string())
    }

    fn get(&self, path: &str) -> Result<(Vec<u8>, reqwest::StatusCode), String> {
        let response = self.request(path)?;
        let status = response.status();
        let bytes = response.bytes().map_err(|err| err.to_string())?.to_vec();
        Ok((bytes, status))
    }

    pub fn search(&self) -> Result<Vec<serde_json::Value>, String> {
        let (body, status) = self.get("/api/search?type=dash-db")?;
        let text = String::from_utf8_lossy(&body).into_owned();
        if !status.is_success() {
            return Err(format!("HTTP error {}: returns {text}", status.as_u16()));
        }
        serde_json::from_slice(&body).map_err(|err| err.to_string())
    }

    pub fn search_page(&self, page: u64) -> Result<Vec<FoundBoard>, String> {
        let (body, status) = self.get(&format!("/api/search?page={page}&type=dash-db"))?;
        let text = String::from_utf8_lossy(&body).into_owned();
        if !status.is_success() {
            return Err(format!("HTTP error {}: returns {text}", status.as_u16()));
        }
        serde_json::from_slice(&body).map_err(|err| err.to_string())
    }

    pub fn get_dashboard(&self, uid: &str) -> Result<Board, String> {
        self.get_dashboard_by_uid(uid)
    }

    pub fn get_raw_dashboard_by_uid(&self, uid: &str) -> Result<Vec<u8>, String> {
        let (body, status) = self.get(&format!("/api/dashboards/uid/{uid}"))?;
        let text = String::from_utf8_lossy(&body).into_owned();
        if !status.is_success() {
            return Err(format!("HTTP error {}: returns {text}", status.as_u16()));
        }
        #[derive(serde::Deserialize)]
        struct Envelope {
            #[serde(default)]
            dashboard: Option<serde_json::Value>,
        }
        let envelope: Envelope =
            serde_json::from_slice(&body).map_err(|err| format!("unmarshal board: {err}"))?;
        serde_json::to_vec(&envelope.dashboard.unwrap_or(serde_json::Value::Null))
            .map_err(|err| err.to_string())
    }

    pub fn get_dashboard_by_uid(&self, uid: &str) -> Result<Board, String> {
        let raw = self.get_raw_dashboard_by_uid(uid)?;
        serde_json::from_slice(&raw).map_err(|err| err.to_string())
    }
}
