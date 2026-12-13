//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/astmapper/subquery_spin_off_stats.go.

use std::cell::Cell;
use std::rc::Rc;

/// Statistics collected while spinning off subqueries.
#[derive(Clone, Debug, Default)]
pub struct SubquerySpinOffMapperStats {
    spun_off_subqueries: Rc<Cell<i64>>,
    downstream_queries: Rc<Cell<i64>>,
}

impl SubquerySpinOffMapperStats {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn add_spun_off_subquery(&self) {
        self.spun_off_subqueries
            .set(self.spun_off_subqueries.get() + 1);
    }

    pub fn add_downstream_query(&self) {
        self.downstream_queries
            .set(self.downstream_queries.get() + 1);
    }

    pub fn spun_off_subqueries(&self) -> i64 {
        self.spun_off_subqueries.get()
    }

    pub fn downstream_queries(&self) -> i64 {
        self.downstream_queries.get()
    }
}
