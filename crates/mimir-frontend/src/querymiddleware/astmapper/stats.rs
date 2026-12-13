//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/astmapper/stats.go.

use std::cell::Cell;
use std::rc::Rc;

/// Statistics collected while mapping (sharding) an expression.
#[derive(Clone, Debug, Default)]
pub struct MapperStats {
    sharded_queries: Rc<Cell<i64>>,
}

impl MapperStats {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn add_sharded_queries(&self, num: i64) {
        self.sharded_queries.set(self.sharded_queries.get() + num);
    }

    pub fn get_sharded_queries(&self) -> i64 {
        self.sharded_queries.get()
    }
}
