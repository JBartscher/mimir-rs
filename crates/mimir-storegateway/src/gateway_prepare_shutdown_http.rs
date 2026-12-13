//! Ported from github.com/grafana/mimir/pkg/storegateway/gateway_prepare_shutdown_http.go

use crate::gateway::StoreGateway;

pub const PREPARE_SHUTDOWN_SET: &str = "set\n";
pub const PREPARE_SHUTDOWN_UNSET: &str = "unset\n";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PrepareShutdownResponse {
    pub status: u16,
    pub body: String,
}

impl StoreGateway {
    pub fn prepare_shutdown_handler(&self, method: &str) -> PrepareShutdownResponse {
        if self.state() != mimir_common::services::State::Running {
            return PrepareShutdownResponse {
                status: 503,
                body: String::new(),
            };
        }
        let path = mimir_common::shutdownmarker::get_path(&self.storage_cfg.bucket_store.sync_dir);
        match method {
            "GET" => match mimir_common::shutdownmarker::exists(&path) {
                Ok(true) => PrepareShutdownResponse {
                    status: 200,
                    body: PREPARE_SHUTDOWN_SET.to_string(),
                },
                Ok(false) => PrepareShutdownResponse {
                    status: 200,
                    body: PREPARE_SHUTDOWN_UNSET.to_string(),
                },
                Err(_) => PrepareShutdownResponse {
                    status: 500,
                    body: String::new(),
                },
            },
            "POST" => match mimir_common::shutdownmarker::create(&path) {
                Ok(()) => {
                    self.set_prepare_shutdown();
                    PrepareShutdownResponse {
                        status: 204,
                        body: String::new(),
                    }
                }
                Err(_) => PrepareShutdownResponse {
                    status: 500,
                    body: String::new(),
                },
            },
            "DELETE" => match mimir_common::shutdownmarker::remove(&path) {
                Ok(()) => {
                    self.unset_prepare_shutdown();
                    PrepareShutdownResponse {
                        status: 204,
                        body: String::new(),
                    }
                }
                Err(_) => PrepareShutdownResponse {
                    status: 500,
                    body: String::new(),
                },
            },
            _ => PrepareShutdownResponse {
                status: 405,
                body: String::new(),
            },
        }
    }
}

#[derive(Default)]
pub struct PrepareShutdownState {
    pub requested: std::sync::atomic::AtomicBool,
}
