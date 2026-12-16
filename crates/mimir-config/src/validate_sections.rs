//! Config validation of the sections kept as effective YAML (`extra_sections`).
//!
//! Ported from:
//! - github.com/grafana/mimir/pkg/ruler/ruler.go (`Config.Validate`), distributor_client.go,
//!   remotequerier.go (`QueryFrontendConfig.Validate`)
//! - github.com/grafana/mimir/pkg/distributor/distributor.go, push.go (`RetryConfig.Validate`)
//! - github.com/grafana/mimir/pkg/util/reactivelimiter/reactivelimiter.go
//! - github.com/grafana/mimir/pkg/querier/querier.go, querier/engine/config.go,
//!   streamingpromql/config.go, streamingpromql/optimize/plan/rangevectorsplitting/cache/config.go
//! - github.com/grafana/mimir/pkg/querier/worker/worker.go
//! - github.com/grafana/mimir/pkg/frontend/config.go, frontend/v2/frontend.go,
//!   frontend/transport/handler.go, frontend/querymiddleware/{roundtrip,results_cache,
//!   cardinality_estimation_cache}.go
//! - github.com/grafana/mimir/pkg/storegateway/gateway.go, dynamic_replication.go
//! - github.com/grafana/mimir/pkg/compactor/compactor.go, executor.go,
//!   compactor/scheduler/{scheduler,persistence_bbolt}.go
//! - github.com/grafana/mimir/pkg/scheduler/scheduler.go, scheduler/schedulerdiscovery/config.go
//! - github.com/grafana/mimir/pkg/usagetracker/tracker.go (`validateCommon`)
//! - github.com/grafana/dskit/grpcclient/grpcclient.go, cache/{cache,memcached_client,compression}.go

use serde_yaml::Value;

use crate::duration::{format_go_duration, parse_go_duration};
use crate::error::ConfigError;
use crate::limits::LimitsConfig;
use crate::MimirConfig;

const SECOND: i64 = 1_000_000_000;
const MILLISECOND: i64 = 1_000_000;
const HOUR: i64 = 3600 * SECOND;

fn err(msg: impl Into<String>) -> ConfigError {
    ConfigError::Validation(msg.into())
}

fn wrap(prefix: &str, e: ConfigError) -> ConfigError {
    match e {
        ConfigError::Validation(msg) => err(format!("{prefix}: {msg}")),
        other => err(format!("{prefix}: {other}")),
    }
}

/// Typed reads of an effective YAML section, falling back to Go zero values.
struct Sec<'a>(&'a Value);

impl<'a> Sec<'a> {
    fn get(&self, path: &[&str]) -> Option<&'a Value> {
        let mut cur = self.0;
        for seg in path {
            cur = cur.get(*seg)?;
        }
        Some(cur)
    }

    fn sub(&self, path: &[&str]) -> Sec<'a> {
        static NULL: Value = Value::Null;
        Sec(self.get(path).unwrap_or(&NULL))
    }

    fn str(&self, path: &[&str]) -> String {
        match self.get(path) {
            Some(Value::String(s)) => s.clone(),
            Some(Value::Number(n)) => n.to_string(),
            Some(Value::Bool(b)) => b.to_string(),
            _ => String::new(),
        }
    }

    fn bool(&self, path: &[&str]) -> bool {
        match self.get(path) {
            Some(Value::Bool(b)) => *b,
            Some(Value::String(s)) => crate::types::parse_go_bool(s).unwrap_or(false),
            _ => false,
        }
    }

    fn int(&self, path: &[&str]) -> i64 {
        match self.get(path) {
            Some(Value::Number(n)) => n
                .as_i64()
                .or_else(|| n.as_u64().map(|u| i64::try_from(u).unwrap_or(i64::MAX)))
                .or_else(|| n.as_f64().map(|f| f as i64))
                .unwrap_or(0),
            Some(Value::String(s)) => crate::flags::go_parse_int(s).unwrap_or(0),
            _ => 0,
        }
    }

    fn float(&self, path: &[&str]) -> f64 {
        match self.get(path) {
            Some(Value::Number(n)) => n.as_f64().unwrap_or(0.0),
            Some(Value::String(s)) => s.parse().unwrap_or(0.0),
            _ => 0.0,
        }
    }

    /// `time.Duration` in nanoseconds.
    fn dur(&self, path: &[&str]) -> i64 {
        match self.get(path) {
            Some(Value::String(s)) => parse_go_duration(s).unwrap_or(0),
            Some(Value::Number(n)) => n.as_i64().unwrap_or(0),
            _ => 0,
        }
    }

    /// `[]string` / `flagext.StringSliceCSV` (`""` is empty).
    fn list(&self, path: &[&str]) -> Vec<String> {
        match self.get(path) {
            Some(Value::Sequence(items)) => items
                .iter()
                .map(|v| v.as_str().map(str::to_string).unwrap_or_default())
                .collect(),
            Some(Value::String(s)) if !s.is_empty() => s.split(',').map(str::to_string).collect(),
            _ => Vec::new(),
        }
    }
}

/// dskit `grpcclient.Config.Validate` with Mimir's `s2` custom compressor.
fn validate_grpc_client(c: &Sec<'_>) -> Result<(), ConfigError> {
    let compression = c.str(&["grpc_compression"]);
    if !matches!(compression.as_str(), "gzip" | "snappy" | "" | "s2") {
        return Err(err(format!(
            "unsupported compression type: {compression:?}"
        )));
    }
    Ok(())
}

/// dskit `cache.MemcachedClientConfig.Validate`.
fn validate_memcached(c: &Sec<'_>) -> Result<(), ConfigError> {
    if c.list(&["addresses"]).is_empty() {
        return Err(err("no memcached addresses provided"));
    }
    if c.int(&["max_async_concurrency"]) <= 0 {
        return Err(err("max async concurrency must be positive"));
    }
    if c.dur(&["addresses_lookup_period"]) <= 0 {
        return Err(err("address lookup period must be greater than 0"));
    }
    if c.int(&["free_list_shards"]) <= 0 {
        return Err(err("free list shards must be greater than 0"));
    }
    Ok(())
}

/// `ResultsCacheConfig.Validate` shape shared by the query-frontend results cache and the MQE
/// intermediate results cache.
fn validate_results_cache(c: &Sec<'_>, what: &str) -> Result<(), ConfigError> {
    let backend = c.str(&["backend"]);
    if !backend.is_empty() && backend != "memcached" {
        return Err(err(format!(
            "unsupported cache backend: {backend:?}, supported values: [memcached]"
        )));
    }
    if backend == "memcached" {
        validate_memcached(&c.sub(&["memcached"])).map_err(|e| wrap(what, e))?;
    }
    let compression = c.str(&["compression"]);
    if !compression.is_empty() && compression != "snappy" {
        return Err(wrap(what, err("unsupported compression")));
    }
    Ok(())
}

/// dskit `cache.BackendConfig.Validate`.
fn validate_cache_backend(c: &Sec<'_>) -> Result<(), ConfigError> {
    let backend = c.str(&["backend"]);
    if !backend.is_empty() && backend != "memcached" {
        return Err(err(format!("unsupported cache backend: {backend}")));
    }
    if backend == "memcached" {
        return validate_memcached(&c.sub(&["memcached"]));
    }
    Ok(())
}

fn dns_prefix_ok(address: &str) -> bool {
    !address.starts_with("dns://") || address.starts_with("dns:///")
}

impl MimirConfig {
    fn section(&self, name: &str) -> Result<Value, ConfigError> {
        self.effective_section_value_unmasked(name)
    }

    /// `ruler.Config.Validate(limits)`.
    pub(crate) fn validate_ruler_section(&self, limits: &LimitsConfig) -> Result<(), ConfigError> {
        if limits.ruler_tenant_shard_size < 0 {
            return Err(err(
                "invalid tenant shard size, the value must be greater or equal to 0",
            ));
        }
        let v = self.section("ruler")?;
        let r = Sec(&v);
        validate_grpc_client(&r.sub(&["ruler_client"]))
            .map_err(|e| wrap("invalid ruler gRPC client config", e))?;

        let qf = r.sub(&["query_frontend"]);
        let format = qf.str(&["query_result_response_format"]);
        if format != "json" && format != "protobuf" {
            return Err(wrap(
                "invalid ruler query-frontend config",
                err(format!(
                    "unknown query result response format '{format}'. Supported values: json, protobuf"
                )),
            ));
        }
        let qf_address = qf.str(&["address"]);
        if !dns_prefix_ok(&qf_address) {
            return Err(wrap(
                "invalid ruler query-frontend config",
                err(format!(
                    "address must have \"dns:///\" prefix when using GRPC service discovery, got: {qf_address:?}"
                )),
            ));
        }

        if r.bool(&["rule_evaluation_write_enabled"]) {
            let d = r.sub(&["distributor"]);
            let wrap_d = |e: ConfigError| {
                wrap(
                    "invalid ruler distributor config",
                    wrap("ruler's distributor client gRPC settings", e),
                )
            };
            validate_grpc_client(&d.sub(&["grpc_client_config"])).map_err(wrap_d)?;
            let address = d.str(&["address"]);
            if !address.is_empty() {
                let derr = |m: String| wrap("invalid ruler distributor config", err(m));
                if d.dur(&["remote_timeout"]) <= 0 {
                    return Err(derr("remote timeout must be greater than 0".to_string()));
                }
                if address.starts_with("http://") || address.starts_with("https://") {
                    return Err(derr(format!(
                        "ruler's distributor client address must be a gRPC address, got HTTP(S) address: {address:?}"
                    )));
                }
                if !dns_prefix_ok(&address) {
                    return Err(derr(format!(
                        "ruler's distributor client address must have \"dns:///\" prefix when using gRPC service discovery, got: {address:?}"
                    )));
                }
            }
        }

        if r.float(&["independent_rule_evaluation_concurrency_min_duration_percentage"]) < 0.0 {
            return Err(err("invalid tenant minimum duration percentage for rule evaluation concurrency, the value must be greater or equal to 0"));
        }
        if r.dur(&["ring_change_debounce"]) >= r.dur(&["ring_change_max_debounce"]) {
            return Err(err(
                "invalid ring change debounce, the value must be less than the ring change max debounce",
            ));
        }
        Ok(())
    }

    /// `distributor.Config.Validate(limits, compartments)`.
    pub(crate) fn validate_distributor_section(
        &self,
        limits: &LimitsConfig,
    ) -> Result<(), ConfigError> {
        if limits.ingestion_tenant_shard_size < 0 {
            return Err(err(
                "invalid tenant shard size, the value must be greater than or equal to zero",
            ));
        }
        let v = self.section("distributor")?;
        let d = Sec(&v);
        let write_compartment_id = d.int(&["write_compartment_id"]);
        if self.compartments.enabled {
            let n = self.compartments.write.num_compartments;
            if write_compartment_id < 0 || write_compartment_id >= n {
                return Err(err(format!(
                    "distributor write compartment ID {write_compartment_id} is out of range [0, {n})"
                )));
            }
        } else if write_compartment_id != 0 {
            return Err(err(
                "distributor write compartment ID must be 0 when compartments are disabled",
            ));
        }
        if d.float(&["reactive_limiter", "min_limit_factor"]) < 1.0 {
            return Err(err("min_limit_factor must be >= 1"));
        }
        if d.dur(&["retry_after_header", "min_backoff"]) < SECOND {
            return Err(err("min-backoff should be greater than or equal to 1s"));
        }
        if d.dur(&["retry_after_header", "max_backoff"]) < SECOND {
            return Err(err("max-backoff should be greater than or equal to 1s"));
        }
        Ok(())
    }

    /// `querier.Config.Validate`.
    pub(crate) fn validate_querier_section(&self) -> Result<(), ConfigError> {
        let v = self.section("querier")?;
        let q = Sec(&v);
        let query_engine = q.str(&["query_engine"]);
        if query_engine != "prometheus" && query_engine != "mimir" {
            return Err(err(format!("unknown PromQL engine '{query_engine}'")));
        }
        if q.int(&["streaming_chunks_per_ingester_series_buffer_size"]) == 0 {
            return Err(err(
                "the -querier.streaming-chunks-per-ingester-buffer-size setting must be greater than 0",
            ));
        }
        if q.int(&["streaming_chunks_per_store_gateway_series_buffer_size"]) == 0 {
            return Err(err(
                "the -querier.streaming-chunks-per-store-gateway-buffer-size setting must be greater than 0",
            ));
        }

        let mqe = q.sub(&["mimir_query_engine"]);
        let rvs = mqe.sub(&["range_vector_splitting"]);
        if rvs.bool(&["enabled"]) {
            if rvs.dur(&["split_interval"]) <= 0 {
                return Err(err(
                    "range vector splitting is enabled but split interval is not greater than 0",
                ));
            }
            let cache = rvs.sub(&["intermediate_results_cache"]);
            if cache.str(&["backend"]).is_empty() {
                return Err(err("range vector splitting is enabled but intermediate results cache backend is not configured"));
            }
            validate_results_cache(&cache, "querier intermediate results cache")
                .map_err(|e| wrap("invalid intermediate results cache config", e))?;
        } else if rvs.bool(&["enable_subquery_splitting"]) {
            return Err(err("range vector splitting subqueries is enabled but range vector splitting is not enabled"));
        }

        let ce = mqe.sub(&["cardinality_estimation"]);
        if ce.dur(&["bucket_size"]) < MILLISECOND {
            return Err(err(
                "cardinality estimation bucket size must be at least 1ms",
            ));
        }
        if ce.dur(&["ttl"]) <= 0 {
            return Err(err("cardinality estimation TTL must be greater than zero"));
        }
        if ce.int(&["max_buckets_read_per_selector"]) <= 0 {
            return Err(err(
                "cardinality estimation max buckets read per selector must be greater than zero",
            ));
        }
        if ce.float(&["estimate_update_threshold"]) < 0.0 {
            return Err(err(
                "cardinality estimation update threshold must not be negative",
            ));
        }
        Ok(())
    }

    /// `worker.Config.Validate`. Its `QuerySchedulerDiscovery` is only copied from
    /// `query_scheduler` at module init (`pkg/mimir/modules.go`), so the scheduler-address check
    /// sees the zero mode and never fails during `Config.Validate`.
    pub(crate) fn validate_frontend_worker_section(&self) -> Result<(), ConfigError> {
        let v = self.section("frontend_worker")?;
        let w = Sec(&v);
        validate_grpc_client(&w.sub(&["grpc_client_config"]))?;
        validate_grpc_client(&w.sub(&["query_scheduler_grpc_client_config"]))?;
        Ok(())
    }

    /// `frontend.CombinedFrontendConfig.Validate`.
    pub(crate) fn validate_frontend_section(&self) -> Result<(), ConfigError> {
        let v = self.section("frontend")?;
        let f = Sec(&v);

        // transport.HandlerConfig.Validate.
        let rejected: Vec<String> = f
            .list(&["log_query_request_headers"])
            .into_iter()
            .filter(|h| is_sensitive_header_name(h))
            .collect();
        if !rejected.is_empty() {
            return Err(err(format!(
                "-query-frontend.log-query-request-headers must not contain headers that carry credentials or session material: {}",
                rejected.join(", ")
            )));
        }

        // v2.Config.Validate (scheduler-address check skipped, see the frontend worker).
        if f.int(&["remote_execution_batch_size"]) <= 0 {
            return Err(err("remote execution batch size must be greater than 0"));
        }
        if f.int(&["remote_execution_series_metadata_batch_size"]) <= 0 {
            return Err(err(
                "remote execution series metadata batch size must be greater than 0",
            ));
        }
        validate_grpc_client(&f.sub(&["grpc_client_config"]))?;

        // querymiddleware.Config.Validate.
        let cache_results = f.bool(&["cache_results"]);
        if cache_results && f.dur(&["split_queries_by_interval"]) <= 0 {
            return Err(err("-query-frontend.cache-results may only be enabled in conjunction with -query-frontend.split-queries-by-interval. Please set the latter"));
        }
        let cardinality_based_sharding = f.int(&["query_sharding_target_series_per_shard"]) > 0;
        if cache_results || f.bool(&["cache_errors"]) || cardinality_based_sharding {
            validate_results_cache(&f.sub(&["results_cache"]), "query-frontend results cache")
                .map_err(|e| wrap("invalid query-frontend results cache config", e))?;
        }
        let ce_cache = f.sub(&["cardinality_estimation_cache"]);
        let ce_backend = ce_cache.str(&["backend"]);
        let ce_wrap = "invalid query-frontend cardinality estimation cache config";
        if !ce_backend.is_empty() && ce_backend != "memcached" {
            return Err(wrap(
                ce_wrap,
                err(format!(
                    "unsupported cache backend: {ce_backend:?}, supported values: [memcached]"
                )),
            ));
        }
        if ce_backend == "memcached" {
            validate_memcached(&ce_cache.sub(&["memcached"])).map_err(|e| {
                wrap(
                    ce_wrap,
                    wrap("query-frontend cardinality estimation cache", e),
                )
            })?;
        }
        let format = f.str(&["query_result_response_format"]);
        if format != "json" && format != "protobuf" {
            return Err(err(format!(
                "unknown query result response format '{format}'. Supported values: json, protobuf"
            )));
        }

        let remote_execution = f.bool(&["enable_remote_execution"]);
        let sharded_queries = f.bool(&["parallelize_shardable_queries"]);
        let mqe_sharding = f.bool(&["use_mimir_query_engine_for_sharding"]);
        let mqe_splitting = f.bool(&["use_mimir_query_engine_for_splitting_and_caching_results"]);
        if remote_execution && f.str(&["query_engine"]) != "mimir" {
            return Err(err("remote execution is only supported when the Mimir query engine is in use (-query-frontend.query-engine=mimir)"));
        }
        if sharded_queries && mqe_sharding && !remote_execution {
            return Err(err("using MQE for sharding is only supported when the Mimir query engine is in use (-query-frontend.query-engine=mimir) and remote execution is enabled (-query-frontend.enable-remote-execution=true)"));
        }
        if mqe_splitting {
            if !remote_execution {
                return Err(err("using MQE for splitting and caching results is only supported when remote execution is enabled (-query-frontend.enable-remote-execution=true)"));
            }
            if sharded_queries && !mqe_sharding {
                return Err(err("using MQE for splitting and caching results with sharding enabled (-query-frontend.parallelize-shardable-queries=true) is only supported if running sharding inside MQE is enabled (-query-frontend.use-mimir-query-engine-for-sharding=true)"));
            }
        }
        if f.bool(&["queue_reservation_enabled"]) {
            if !remote_execution {
                return Err(err("queue reservation is only supported when remote execution is enabled (-query-frontend.enable-remote-execution=true)"));
            }
            if !mqe_splitting {
                return Err(err("queue reservation is only supported when splitting and caching results inside MQE is enabled (-query-frontend.use-mimir-query-engine-for-splitting-and-caching-results=true)"));
            }
        }
        Ok(())
    }

    /// `storegateway.Config.Validate(limits, compartments)`.
    pub(crate) fn validate_store_gateway_section(
        &self,
        limits: &LimitsConfig,
    ) -> Result<(), ConfigError> {
        const SHARD: &str = "shard size value must be greater or equal to 0";
        if limits.store_gateway_tenant_shard_size < 0 {
            return Err(err(format!("invalid tenant shard size: {SHARD}")));
        }
        if limits.store_gateway_tenant_shard_size_per_zone < 0 {
            return Err(err(format!("invalid tenant shard size per zone: {SHARD}")));
        }
        if limits.store_gateway_tenant_shard_size_per_zone > 0
            && limits.store_gateway_tenant_shard_size > 0
        {
            return Err(err(
                "tenant shard size must be 0 when tenant shard size per zone is set",
            ));
        }
        let v = self.section("store_gateway")?;
        let s = Sec(&v);
        let dr = s.sub(&["dynamic_replication"]);
        if dr.bool(&["enabled"]) {
            if dr.dur(&["max_time_threshold"]) < HOUR {
                return Err(err("invalid dynamic replication max time threshold, the value must be at least one hour"));
            }
            if dr.int(&["multiple"]) < 2 {
                return Err(err(
                    "invalid dynamic replication factor, the value must be at least 2",
                ));
            }
        }
        let id = s.int(&["read_compartment_id"]);
        if self.compartments.enabled {
            let n = self.compartments.read.num_compartments;
            if id < 0 || id >= n {
                return Err(err(format!(
                    "store-gateway read compartment ID {id} is out of range [0, {n})"
                )));
            }
        } else if id != 0 {
            return Err(err(
                "store-gateway read compartment ID must be 0 when compartments are disabled",
            ));
        }
        Ok(())
    }

    /// `compactor.Config.Validate(compartments, logger)`.
    pub(crate) fn validate_compactor_section(&self) -> Result<(), ConfigError> {
        let v = self.section("compactor")?;
        let c = Sec(&v);
        let ranges: Vec<i64> = c
            .list(&["block_ranges"])
            .iter()
            .map(|s| parse_go_duration(s).unwrap_or(0))
            .collect();
        for i in 1..ranges.len() {
            let (prev, cur) = (ranges[i - 1], ranges[i]);
            if prev == 0 || cur % prev != 0 {
                return Err(err(format!(
                    "compactor block range periods should be divisible by the previous one, but {} is not divisible by {}",
                    format_go_duration(cur),
                    format_go_duration(prev)
                )));
            }
        }
        if c.int(&["max_opening_blocks_concurrency"]) < 1 {
            return Err(err(
                "invalid max-opening-blocks-concurrency value, must be positive",
            ));
        }
        if c.int(&["max_closing_blocks_concurrency"]) < 1 {
            return Err(err(
                "invalid max-closing-blocks-concurrency value, must be positive",
            ));
        }
        if c.int(&["symbols_flushers_concurrency"]) < 1 {
            return Err(err(
                "invalid symbols-flushers-concurrency value, must be positive",
            ));
        }
        if c.int(&["max_block_upload_validation_concurrency"]) < 0 {
            return Err(err(
                "invalid max-block-upload-validation-concurrency value, can't be negative",
            ));
        }
        let order = c.str(&["compaction_jobs_order"]);
        if order != "smallest-range-oldest-blocks-first" && order != "newest-blocks-first" {
            return Err(err("unsupported compaction order (supported values: smallest-range-oldest-blocks-first, newest-blocks-first)"));
        }

        let sc = c.sub(&["scheduler_client"]);
        if !sc.bool(&["enabled"]) {
            if !sc.bool(&["enable_ring_based_cleanup"]) {
                return Err(err("invalid compactor.scheduler-client.enable-ring-based-cleanup, can only be disabled when compactor.scheduler-client.enabled is true"));
            }
        } else {
            if sc.str(&["scheduler_endpoint"]).trim().is_empty() {
                return Err(err("invalid compactor.scheduler-client.scheduler-endpoint, required when compactor.scheduler-client.enabled is true"));
            }
            if sc.dur(&["update_interval"]) <= 0 {
                return Err(err(
                    "invalid compactor.scheduler-client.update-interval, interval must be positive",
                ));
            }
            let leasing_min = sc.dur(&["leasing_min_backoff"]);
            if leasing_min <= 0 {
                return Err(err(
                    "invalid compactor.scheduler-client.leasing-min-backoff, must be positive",
                ));
            }
            if sc.dur(&["leasing_max_backoff"]) <= leasing_min {
                return Err(err("invalid compactor.scheduler-client.leasing-max-backoff, must be greater than min backoff"));
            }
            let update_min = sc.dur(&["update_min_backoff"]);
            if update_min <= 0 {
                return Err(err(
                    "invalid compactor.scheduler-client.update-min-backoff, must be positive",
                ));
            }
            if sc.dur(&["update_max_backoff"]) <= update_min {
                return Err(err("invalid compactor.scheduler-client.update-max-backoff, must be greater than min backoff"));
            }
            validate_cache_backend(&sc.sub(&["metadata_cache"]))?;
            if sc.dur(&["terminating_final_status_timeout"]) <= 0 {
                return Err(err("invalid compactor.scheduler-client.terminating-final-status-timeout, must be positive"));
            }
        }

        let id = c.int(&["read_compartment_id"]);
        if self.compartments.enabled {
            let n = self.compartments.read.num_compartments;
            if id < 0 || id >= n {
                return Err(err(format!(
                    "compactor read compartment ID {id} is out of range [0, {n})"
                )));
            }
        } else if id != 0 {
            return Err(err(
                "compactor read compartment ID must be 0 when compartments are disabled",
            ));
        }
        Ok(())
    }

    /// `compactor/scheduler.Config.Validate`.
    pub(crate) fn validate_compactor_scheduler_section(&self) -> Result<(), ConfigError> {
        let v = self.section("compactor_scheduler")?;
        let s = Sec(&v);
        if s.int(&["max_leases"]) < 0 {
            return Err(err("compactor-scheduler.max-leases must be non-negative"));
        }
        if s.dur(&["lease_duration"]) <= 0 {
            return Err(err("compactor-scheduler.lease-duration must be positive"));
        }
        if s.dur(&["planning_interval"]) <= 0 {
            return Err(err(
                "compactor-scheduler.planning-interval must be positive",
            ));
        }
        if s.dur(&["maintenance_interval"]) <= 0 {
            return Err(err(
                "compactor-scheduler.maintenance-interval must be positive",
            ));
        }
        if s.dur(&["tenant_discovery_interval"]) <= 0 {
            return Err(err(
                "compactor-scheduler.tenant-discovery-interval must be positive",
            ));
        }
        if s.int(&["repeated_failure_report_threshold"]) < 0 {
            return Err(err(
                "compactor-scheduler.repeated-failure-report-threshold must be non-negative",
            ));
        }
        if s.str(&["persistence_type"]) == "bbolt" {
            if s.str(&["bbolt", "dir"]).is_empty() {
                return Err(err("compactor-scheduler.bbolt.dir must be set"));
            }
            if s.int(&["bbolt", "shard_count"]) < 1 {
                return Err(err(
                    "compactor-scheduler.bbolt.shard-count must be at least 1",
                ));
            }
        }
        Ok(())
    }

    /// `scheduler.Config.Validate`.
    pub(crate) fn validate_query_scheduler_section(&self) -> Result<(), ConfigError> {
        let v = self.section("query_scheduler")?;
        let s = Sec(&v);
        if s.bool(&["queue_reservation_enabled"]) && s.dur(&["queue_reservation_timeout"]) <= 0 {
            return Err(err(
                "the queue reservation timeout must be greater than 0 when queue reservation is enabled",
            ));
        }
        let mode = s.str(&["service_discovery_mode"]);
        if mode != "dns" && mode != "ring" {
            return Err(err(
                "unsupported query-scheduler service discovery mode (supported values are: dns, ring)",
            ));
        }
        let max_used = s.int(&["max_used_instances"]);
        if max_used > 0 && mode != "ring" {
            return Err(err("the query-scheduler max used instances can be set only when -query-scheduler.service-discovery-mode is set to 'ring'"));
        }
        if max_used < 0 {
            return Err(err(
                "the query-scheduler max used instances can't be negative",
            ));
        }
        Ok(())
    }

    /// `usagetracker.Config.ValidateForClient` (`validateCommon` when enabled).
    pub(crate) fn validate_usage_tracker_client_section(&self) -> Result<(), ConfigError> {
        let v = self.section("usage_tracker")?;
        let u = Sec(&v);
        if !u.bool(&["enabled"]) {
            return Ok(());
        }
        let is_pow2 = |n: i64| n > 0 && n & (n - 1) == 0;
        let partitions = u.int(&["partitions"]);
        if !is_pow2(partitions) {
            return Err(err(format!(
                "invalid number of partitions {partitions}, must be a power of 2"
            )));
        }
        let num_shards = u.int(&["num_shards"]);
        if !is_pow2(num_shards) || num_shards > 256 {
            return Err(err(format!(
                "invalid number of shards {num_shards}, must be a power of 2 between 1 and 256"
            )));
        }
        let version = u.int(&["tenantshard_impl_version"]);
        if version != 2 {
            return Err(err(format!(
                "unsupported tenant shard map implementation version {version}, the only supported version is 2"
            )));
        }
        Ok(())
    }

    /// `usagetracker.Config.ValidateForUsageTracker`, installed by the binary.
    pub(crate) fn validate_usage_tracker_section(&self) -> Result<(), ConfigError> {
        match USAGE_TRACKER_VALIDATOR.get() {
            Some(f) => f(self).map_err(err),
            None => Ok(()),
        }
    }

    /// `alertmanager.MultitenantAlertmanagerConfig.Validate`.
    pub(crate) fn validate_alertmanager_section(&self) -> Result<(), ConfigError> {
        match ALERTMANAGER_VALIDATOR.get() {
            Some(f) => f(self).map_err(err),
            None => Ok(()),
        }
    }

    /// `exporter.RingConfig.Validate`.
    pub(crate) fn validate_overrides_exporter_ring_section(&self) -> Result<(), ConfigError> {
        let v = self.section("overrides_exporter")?;
        let r = Sec(&v).sub(&["ring"]);
        let min = r.dur(&["wait_stability_min_duration"]);
        if min > 0 && min > r.dur(&["wait_stability_max_duration"]) {
            return Err(err("invalid overrides-exporter.ring config: -overrides-exporter.ring.wait-stability-max-duration must be greater or equal to -overrides-exporter.ring.wait-stability-min-duration"));
        }
        Ok(())
    }
}

pub type UsageTrackerValidator = fn(&MimirConfig) -> Result<(), String>;

static USAGE_TRACKER_VALIDATOR: std::sync::OnceLock<UsageTrackerValidator> =
    std::sync::OnceLock::new();

/// Installs `ValidateForUsageTracker`: its Kafka and bucket checks live in
/// `mimir-usagetracker`, so the binary wires it at startup.
pub fn set_usage_tracker_validator(f: UsageTrackerValidator) {
    let _ = USAGE_TRACKER_VALIDATOR.set(f);
}

pub type AlertmanagerValidator = fn(&MimirConfig) -> Result<(), String>;

static ALERTMANAGER_VALIDATOR: std::sync::OnceLock<AlertmanagerValidator> =
    std::sync::OnceLock::new();

/// Installs `MultitenantAlertmanagerConfig.Validate`: it lives in `mimir-alertmanager`,
/// so the binary wires it at startup.
pub fn set_alertmanager_validator(f: AlertmanagerValidator) {
    let _ = ALERTMANAGER_VALIDATOR.set(f);
}

/// `frontend/transport.isSensitiveHeaderName`.
fn is_sensitive_header_name(h: &str) -> bool {
    let lower = h.to_ascii_lowercase();
    SENSITIVE_HEADERS.contains(&lower.as_str())
}

const SENSITIVE_HEADERS: &[&str] = &[
    "authorization",
    "proxy-authorization",
    "cookie",
    "set-cookie",
    "x-api-key",
    "x-auth-token",
    "x-amz-security-token",
    "authentication-info",
    "www-authenticate",
    "proxy-authenticate",
    "x-csrf-token",
    "x-xsrf-token",
    "x-access-token",
    "x-session-token",
    "x-forwarded-authorization",
    "x-auth-request-access-token",
    "x-id-token",
];
