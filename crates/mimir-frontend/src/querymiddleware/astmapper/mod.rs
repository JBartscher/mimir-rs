//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/astmapper/.

#[allow(clippy::module_inception)] // Ported 1:1 from the Go package astmapper/astmapper.
pub mod astmapper;
pub mod embedded;
pub mod parallel;
pub mod prom2_range_compat;
pub mod sharding;
pub mod stats;
pub mod subquery_spin_off;
pub mod subquery_spin_off_stats;
pub mod subquery_spin_off_wrapper;
