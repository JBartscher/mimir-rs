//! Ported from github.com/grafana/mimir/pkg/streamingpromql/planning/operators.go.

use std::sync::Arc;

use crate::types::Operator;

/// A factory for producing operator instances.
pub trait OperatorFactory: Send + Sync {
    fn produce(&mut self) -> Result<Box<dyn Operator>, String>;
}

pub struct SingleUseOperatorFactory {
    operator: Option<Box<dyn Operator>>,
}

impl SingleUseOperatorFactory {
    pub fn new(operator: Box<dyn Operator>) -> Self {
        Self {
            operator: Some(operator),
        }
    }
}

impl OperatorFactory for SingleUseOperatorFactory {
    fn produce(&mut self) -> Result<Box<dyn Operator>, String> {
        self.operator
            .take()
            .ok_or_else(|| "operator factory has already produced its operator".to_string())
    }
}

pub type SharedOperatorFactory = Arc<std::sync::Mutex<dyn OperatorFactory>>;
