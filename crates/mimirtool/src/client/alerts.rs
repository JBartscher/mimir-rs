//! Ported from github.com/grafana/mimir/pkg/mimirtool/client/alerts.go.

use std::collections::BTreeMap;

use crate::client::client::{ClientError, MimirClient};

pub fn alertmanager_config_path() -> &'static str {
    "/api/v1/alerts"
}

#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
struct ConfigCompat {
    #[serde(default)]
    template_files: BTreeMap<String, String>,
    #[serde(default)]
    alertmanager_config: String,
}

impl MimirClient {
    pub fn get_alertmanager_config(
        &self,
    ) -> Result<(String, BTreeMap<String, String>), ClientError> {
        let response = match self.do_request(reqwest::Method::GET, alertmanager_config_path(), None)
        {
            Ok(response) => response,
            Err(err) => {
                self.logger
                    .debug("no alert config present in response", &[]);
                return Err(err);
            }
        };
        let text = response.text().map_err(|err| err.to_string())?;
        let compat: ConfigCompat = serde_yaml::from_str(&text).map_err(|err| {
            self.logger.debug(
                "failed to unmarshal rule group from response",
                &[("body", text.clone())],
            );
            ClientError::new(format!("unable to unmarshal response: {err}"))
        })?;
        Ok((compat.alertmanager_config, compat.template_files))
    }

    pub fn create_alertmanager_config(
        &self,
        config: &str,
        templates: &BTreeMap<String, String>,
    ) -> Result<(), ClientError> {
        let mut compat = serde_yaml::Mapping::new();
        let mut template_values = serde_yaml::Mapping::new();
        for (name, content) in templates {
            template_values.insert(
                serde_yaml::Value::String(name.clone()),
                serde_yaml::Value::String(content.clone()),
            );
        }
        compat.insert(
            serde_yaml::Value::String("template_files".to_string()),
            serde_yaml::Value::Mapping(template_values),
        );
        compat.insert(
            serde_yaml::Value::String("alertmanager_config".to_string()),
            serde_yaml::Value::String(config.to_string()),
        );
        let payload =
            mimir_config::yaml_v3_emit::marshal_struct(&serde_yaml::Value::Mapping(compat))?;
        self.do_request(
            reqwest::Method::POST,
            alertmanager_config_path(),
            Some(payload.into_bytes()),
        )?;
        Ok(())
    }

    pub fn delete_alertmanager_config(&self) -> Result<(), ClientError> {
        self.do_request(reqwest::Method::DELETE, alertmanager_config_path(), None)
            .map(|_| ())
    }
}
