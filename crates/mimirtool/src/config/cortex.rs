//! Ported from github.com/grafana/mimir/pkg/mimirtool/config/cortex.go.

use super::cortex_tables::*;

use super::cortex_helpers::*;
use super::mapping::{
    BestEffortDirectMapper, Mapper, MapperFn, MultiMapper, PathMapper, RenameMapping,
};
use super::value::Value;

pub const REMOVED_PARAMETERS: &[&str] = REMOVED_CONFIG_PATHS_ONLY;
pub use super::cortex_tables::CHANGED_PARAMETERS;

fn rename_table(
    entries: &'static [(&'static str, &'static str)],
) -> Vec<(&'static str, RenameMapping)> {
    entries
        .iter()
        .map(|(from, to)| (*from, RenameMapping::Rename(to)))
        .collect()
}

pub fn cortex_to_mimir_mapper() -> MultiMapper {
    MultiMapper(vec![
        Box::new(MapperFn(map_cortex_instance_interface_names())),
        Box::new(BestEffortDirectMapper),
        Box::new(MapperFn(alertmanager_url_mapper_func)),
        Box::new(MapperFn(alertmanager_storage_mapper_func)),
        Box::new(MapperFn(ruler_storage_mapper_func)),
        Box::new(MapperFn(map_s3_sse("alertmanager"))),
        Box::new(MapperFn(map_s3_sse("ruler"))),
        Box::new(PathMapper {
            path_mappings: rename_table(CORTEX_RENAMES),
        }),
        Box::new(MapperFn(update_kv_store_value)),
        Box::new(MapperFn(map_memcached_addresses(
            "query_range.results_cache.cache.memcached_client",
            "frontend.results_cache.memcached",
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
        Box::new(MapperFn(map_cortex_ring_instance_id_defaults)),
        Box::new(MapperFn(map_query_frontend_backend)),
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
    ])
}

pub fn update_kv_store_value(
    source: &mut dyn super::mapping::Parameters,
    target: &mut dyn super::mapping::Parameters,
) -> Result<(), String> {
    for (store_path, sharding_enabled_path) in KV_STORE_FIELDS {
        let kv_store = source
            .get_value(store_path)
            .cloned()
            .map_err(|err| format!("{err}: could not find {store_path}"))?;
        if !kv_store.is_unset() {
            continue;
        }

        let mut ring_used = false;
        let mut target_store_path = (*store_path).to_string();

        match *store_path {
            "ingester.lifecycler.ring.kvstore.store" => {
                target_store_path = "ingester.ring.kvstore.store".to_string();
                let consul = source
                    .get_value("ingester.lifecycler.ring.kvstore.consul.host")
                    .cloned()
                    .map_err(|err| format!("{err}: could not find {sharding_enabled_path}"))?;
                if !consul.is_unset() {
                    ring_used = true;
                }
            }
            "distributor.ring.kvstore.store" => {
                let enabled = source
                    .get_value(sharding_enabled_path)
                    .cloned()
                    .map_err(|err| format!("{err}: could not find {sharding_enabled_path}"))?;
                ring_used = enabled.as_string() == "global";
            }
            _ => {
                let enabled = source
                    .get_value(sharding_enabled_path)
                    .cloned()
                    .map_err(|err| format!("{err}: could not find {sharding_enabled_path}"))?;
                ring_used = enabled.as_bool();
            }
        }

        if !ring_used {
            continue;
        }

        target
            .set_value(&target_store_path, Value::String("consul".to_string()))
            .map_err(|err| format!("{err}: failed to update {target_store_path}"))?;
    }
    Ok(())
}

pub fn alertmanager_url_mapper_func(
    source: &mut dyn super::mapping::Parameters,
    target: &mut dyn super::mapping::Parameters,
) -> Result<(), String> {
    let am_discovery = source
        .get_value("ruler.enable_alertmanager_discovery")
        .cloned()
        .map_err(|err| format!("{err}: could not convert ruler.enable_alertmanager_discovery"))?;
    if !am_discovery.as_bool() {
        return Ok(());
    }

    let am_url = source
        .get_value("ruler.alertmanager_url")
        .cloned()
        .map_err(|err| format!("{err}: could not get ruler.alertmanager_url"))?;
    let urls = am_url
        .as_string()
        .split(',')
        .map(|url| format!("dnssrvnoa+{url}"))
        .collect::<Vec<_>>()
        .join(",");
    target.set_value("ruler.alertmanager_url", Value::String(urls))
}

pub fn alertmanager_storage_mapper_func(
    source: &mut dyn super::mapping::Parameters,
    target: &mut dyn super::mapping::Parameters,
) -> Result<(), String> {
    map_dot_storage(AM_STORAGE_RENAMES, source, target)
}

pub fn ruler_storage_mapper_func(
    source: &mut dyn super::mapping::Parameters,
    target: &mut dyn super::mapping::Parameters,
) -> Result<(), String> {
    map_dot_storage(RULER_STORAGE_RENAMES, source, target)
}

fn different_from_default(params: &dyn super::mapping::Parameters, path: &str) -> bool {
    let Ok(value) = params.get_value(path) else {
        return false;
    };
    let Ok(default_value) = params.get_default_value(path) else {
        return false;
    };
    !value.is_unset() && value != default_value
}

fn map_dot_storage(
    path_renames: &'static [(&'static str, &'static str)],
    source: &mut dyn super::mapping::Parameters,
    target: &mut dyn super::mapping::Parameters,
) -> Result<(), String> {
    let mut mappings = Vec::new();
    for (dot_storage_path, storage_path) in path_renames {
        if different_from_default(source, dot_storage_path) {
            mappings.push((*dot_storage_path, RenameMapping::Rename(storage_path)));
            continue;
        }
        if different_from_default(source, storage_path) {
            mappings.push((*storage_path, RenameMapping::Rename(storage_path)));
        }
    }
    let mapper = PathMapper {
        path_mappings: mappings,
    };
    mapper.do_map(source, target)
}

pub fn map_s3_sse(
    prefix: &'static str,
) -> impl Fn(
    &mut dyn super::mapping::Parameters,
    &mut dyn super::mapping::Parameters,
) -> Result<(), String> {
    move |source, target| {
        let sse_encryption_path = format!("{prefix}.storage.s3.sse_encryption");
        let sse_type_path = format!("{prefix}_storage.s3.sse.type");
        let enabled = source
            .get_value(&sse_encryption_path)
            .cloned()
            .map_err(|err| err.to_string())?;
        if enabled.as_bool() && target.must_get_value(&sse_type_path).is_unset() {
            target.set_value(&sse_type_path, Value::String("SSE-S3".to_string()))?;
        }
        Ok(())
    }
}
