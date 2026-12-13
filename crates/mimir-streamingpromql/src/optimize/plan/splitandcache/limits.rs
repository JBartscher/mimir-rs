//! Limits consulted by the split-and-cache optimization pass and cache operator.

#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct CacheLimits {
    pub min_results_cache_ttl_ms: i64,
    pub min_out_of_order_results_cache_ttl_ms: i64,
    pub max_cache_freshness_ms: i64,
    pub max_out_of_order_time_window_ms: i64,
    pub allow_caching_unaligned_queries: bool,
}

pub trait LimitsProvider {
    fn get_min_results_cache_ttl(&self) -> Result<i64, String>;
    fn get_min_out_of_order_results_cache_ttl(&self) -> Result<i64, String>;
    fn get_max_cache_freshness(&self) -> Result<i64, String>;
    fn get_max_out_of_order_time_window(&self) -> Result<i64, String>;
    fn allow_caching_unaligned_queries(&self) -> Result<bool, String>;
}

impl LimitsProvider for CacheLimits {
    fn get_min_results_cache_ttl(&self) -> Result<i64, String> {
        Ok(self.min_results_cache_ttl_ms)
    }

    fn get_min_out_of_order_results_cache_ttl(&self) -> Result<i64, String> {
        Ok(self.min_out_of_order_results_cache_ttl_ms)
    }

    fn get_max_cache_freshness(&self) -> Result<i64, String> {
        Ok(self.max_cache_freshness_ms)
    }

    fn get_max_out_of_order_time_window(&self) -> Result<i64, String> {
        Ok(self.max_out_of_order_time_window_ms)
    }

    fn allow_caching_unaligned_queries(&self) -> Result<bool, String> {
        Ok(self.allow_caching_unaligned_queries)
    }
}
