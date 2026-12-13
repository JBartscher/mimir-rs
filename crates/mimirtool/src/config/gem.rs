//! Ported from github.com/grafana/mimir/pkg/mimirtool/config/gem.go.

use super::cortex::{
    alertmanager_storage_mapper_func, alertmanager_url_mapper_func, map_s3_sse,
    ruler_storage_mapper_func, update_kv_store_value,
};
use super::cortex_helpers::{
    map_cortex_ring_instance_id_defaults, map_memcached_addresses, map_query_frontend_backend,
    map_ruler_alertmanager_s3_buckets, map_ruler_alertmanager_s3_url, set_old_default_explicitly,
    set_old_default_with_new_path_explicitly,
};
use super::cortex_tables::{CORTEX_RENAMES, GEM_REMOVED_PATHS, REMOVED_CLI_OPTIONS};
use super::gem_tables::GEM_IFACE_NAMES;
use super::gem_tables::GEM_RENAMES;
use super::mapping::{BestEffortDirectMapper, MapperFn, MultiMapper, PathMapper, RenameMapping};
use super::value::Value;

pub const REMOVED_PARAMETERS: &[&str] = GEM_REMOVED_PATHS;
pub use super::gem_tables::CHANGED_PARAMETERS;
pub const REMOVED_CLI_FLAGS: &[&str] = REMOVED_CLI_OPTIONS;

pub fn gem_170_to_gem_mapper() -> MultiMapper {
    let mut renames = GEM_RENAMES
        .iter()
        .copied()
        .filter(|(from, _)| {
            *from != "blocks_storage.tsdb.max_exemplars"
                && *from != "query_range.parallelise_shardable_queries"
        })
        .collect::<Vec<_>>();
    for (from, to) in CORTEX_RENAMES {
        if *from == "blocks_storage.tsdb.max_exemplars"
            || *from == "query_range.parallelise_shardable_queries"
        {
            continue;
        }
        if !renames.iter().any(|(existing, _)| existing == from) {
            renames.push((from, to));
        }
    }
    MultiMapper(vec![
        Box::new(MapperFn(
            super::cortex_helpers::map_instance_interface_names(GEM_IFACE_NAMES),
        )),
        Box::new(BestEffortDirectMapper),
        Box::new(MapperFn(alertmanager_url_mapper_func)),
        Box::new(MapperFn(alertmanager_storage_mapper_func)),
        Box::new(MapperFn(ruler_storage_mapper_func)),
        Box::new(MapperFn(map_s3_sse("alertmanager"))),
        Box::new(MapperFn(map_s3_sse("ruler"))),
        Box::new(PathMapper {
            path_mappings: renames
                .into_iter()
                .map(|(from, to)| (from, RenameMapping::Rename(to)))
                .collect(),
        }),
        Box::new(MapperFn(update_kv_store_value)),
        Box::new(MapperFn(map_memcached_addresses(
            "query_range.results_cache.cache.memcached_client",
            "frontend.results_cache.memcached",
        ))),
        Box::new(MapperFn(map_memcached_addresses(
            "graphite.querier.metric_name_cache.memcached_client",
            "graphite.querier.metric_name_cache.memcached",
        ))),
        Box::new(MapperFn(map_memcached_addresses(
            "graphite.querier.aggregation_cache.memcached_client",
            "graphite.querier.aggregation_cache.memcached",
        ))),
        Box::new(MapperFn(map_ruler_alertmanager_s3_url(
            "alertmanager.storage",
            "alertmanager_storage",
        ))),
        Box::new(MapperFn(map_ruler_alertmanager_s3_url(
            "ruler.storage",
            "ruler_storage",
        ))),
        Box::new(MapperFn(map_ruler_alertmanager_s3_buckets(
            "alertmanager.storage",
            "alertmanager_storage",
        ))),
        Box::new(MapperFn(map_ruler_alertmanager_s3_buckets(
            "ruler.storage",
            "ruler_storage",
        ))),
        Box::new(MapperFn(set_old_default_explicitly(
            "server.http_listen_port",
        ))),
        Box::new(MapperFn(set_old_default_explicitly("auth.type"))),
        Box::new(MapperFn(map_query_frontend_backend)),
        Box::new(MapperFn(map_cortex_ring_instance_id_defaults)),
        Box::new(MapperFn(map_admin_api_ring_instance_id_defaults)),
        Box::new(MapperFn(set_old_default_explicitly(
            "blocks_storage.backend",
        ))),
        Box::new(MapperFn(set_old_default_explicitly(
            "ruler_storage.backend",
        ))),
        Box::new(MapperFn(set_old_default_explicitly(
            "alertmanager_storage.backend",
        ))),
        Box::new(MapperFn(set_old_default_with_new_path_explicitly(
            "querier.active_query_tracker_dir",
            "activity_tracker.filepath",
        ))),
        Box::new(MapperFn(set_old_default_explicitly(
            "alertmanager.data_dir",
        ))),
        Box::new(MapperFn(set_old_default_explicitly(
            "blocks_storage.filesystem.dir",
        ))),
        Box::new(MapperFn(set_old_default_explicitly("compactor.data_dir"))),
        Box::new(MapperFn(set_old_default_explicitly("ruler.rule_path"))),
        Box::new(MapperFn(set_old_default_explicitly(
            "ruler_storage.filesystem.dir",
        ))),
        Box::new(MapperFn(set_old_default_explicitly(
            "graphite.querier.schemas.backend",
        ))),
    ])
}

fn map_admin_api_ring_instance_id_defaults(
    _source: &mut dyn super::mapping::Parameters,
    target: &mut dyn super::mapping::Parameters,
) -> Result<(), String> {
    target.set_default_value("admin_api.leader_election.ring.instance_id", Value::Unset)
}

pub fn gem_170_to_gem_mapper_compat() -> MultiMapper {
    gem_170_to_gem_mapper()
}
