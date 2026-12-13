//! Mapping helpers ported from github.com/grafana/mimir/pkg/mimirtool/config/cortex.go.

use super::mapping::Parameters;
use super::value::Value;

fn set_value(target: &mut dyn Parameters, path: &str, value: Value) -> Result<(), String> {
    target.set_value(path, value)
}

fn set_default(target: &mut dyn Parameters, path: &str, value: Value) -> Result<(), String> {
    target.set_default_value(path, value)
}

fn source_value(source: &dyn Parameters, path: &str) -> Value {
    source.get_value(path).cloned().unwrap_or(Value::Unset)
}

fn source_default(source: &dyn Parameters, path: &str) -> Value {
    source
        .get_default_value(path)
        .cloned()
        .unwrap_or(Value::Unset)
}

fn target_default(target: &dyn Parameters, path: &str) -> Value {
    target
        .get_default_value(path)
        .cloned()
        .unwrap_or(Value::Unset)
}

pub fn map_instance_interface_names(
    entries: &'static [(&'static str, &'static str)],
) -> impl Fn(&mut dyn Parameters, &mut dyn Parameters) -> Result<(), String> {
    move |source, target| {
        for (from, to) in entries {
            set_default(target, to, Value::Unset)?;
            let value = source_value(source, from);
            if !value.is_unset() {
                set_value(target, to, value)?;
            } else {
                let _ = target.delete(to);
            }
        }
        Ok(())
    }
}

pub fn map_cortex_instance_interface_names(
) -> impl Fn(&mut dyn Parameters, &mut dyn Parameters) -> Result<(), String> {
    map_instance_interface_names(super::cortex_tables::CORTEX_IFACE_NAMES)
}

pub fn map_cortex_ring_instance_id_defaults(
    _source: &mut dyn Parameters,
    target: &mut dyn Parameters,
) -> Result<(), String> {
    for path in [
        "alertmanager.sharding_ring.instance_id",
        "compactor.sharding_ring.instance_id",
        "distributor.ring.instance_id",
        "ingester.ring.instance_id",
        "ruler.ring.instance_id",
        "store_gateway.sharding_ring.instance_id",
    ] {
        set_default(target, path, Value::Unset)?;
    }
    Ok(())
}

pub fn map_query_frontend_backend(
    source: &mut dyn Parameters,
    target: &mut dyn Parameters,
) -> Result<(), String> {
    if source_value(source, "query_range.cache_results").as_bool() {
        target.set_value(
            "frontend.results_cache.backend",
            Value::String("memcached".to_string()),
        )?;
    }
    Ok(())
}

pub fn map_memcached_addresses(
    old_prefix: &'static str,
    new_prefix: &'static str,
) -> impl Fn(&mut dyn Parameters, &mut dyn Parameters) -> Result<(), String> {
    move |source, target| {
        let preset = source_value(source, &format!("{old_prefix}.addresses")).as_string();
        if !preset.is_empty() {
            return Ok(());
        }
        let hostname = source_value(source, &format!("{old_prefix}.host"));
        let service = source_value(source, &format!("{old_prefix}.service"));
        if hostname.is_unset() || service.is_unset() {
            return Ok(());
        }
        target.set_value(
            &format!("{new_prefix}.addresses"),
            Value::String(format!(
                "dnssrvnoa+_{}._tcp.{}",
                service.as_string(),
                hostname.as_string()
            )),
        )
    }
}

pub fn map_ruler_alertmanager_s3_url(
    old_prefix: &'static str,
    new_prefix: &'static str,
) -> impl Fn(&mut dyn Parameters, &mut dyn Parameters) -> Result<(), String> {
    move |source, target| {
        let endpoint_path = format!("{new_prefix}.s3.endpoint");
        let current = target
            .get_value(&endpoint_path)
            .cloned()
            .unwrap_or(Value::Unset);
        if !current.is_unset() && current != target_default(target, &endpoint_path) {
            return Ok(());
        }
        let raw = source_value(source, &format!("{old_prefix}.s3.s3"));
        if raw.is_unset() || raw.as_string().is_empty() {
            return Ok(());
        }
        let url = url::Url::parse(&raw.as_string()).map_err(|err| err.to_string())?;
        if url.scheme() == "inmemory" {
            return Err(format!(
                "{old_prefix}.s3.s3: inmemory s3 storage is no longer supported, please provide a real s3 endpoint"
            ));
        }
        let username = url.username().to_string();
        let password = url.password().unwrap_or("").to_string();
        for (path, value) in [
            (format!("{new_prefix}.s3.secret_access_key"), password),
            (format!("{new_prefix}.s3.access_key_id"), username),
        ] {
            let current = source_value(target, &path).as_string();
            if !value.is_empty() && current.is_empty() {
                target.set_value(&path, Value::String(value))?;
            }
        }
        target.set_value(
            &endpoint_path,
            Value::String(url.host_str().unwrap_or("").to_string()),
        )?;
        if let Some(port) = url.port() {
            target.set_value(
                &endpoint_path,
                Value::String(format!("{}:{port}", url.host_str().unwrap_or(""))),
            )?;
        }
        Ok(())
    }
}

pub fn map_ruler_alertmanager_s3_buckets(
    old_prefix: &'static str,
    new_prefix: &'static str,
) -> impl Fn(&mut dyn Parameters, &mut dyn Parameters) -> Result<(), String> {
    move |source, target| {
        let bucket_path = format!("{new_prefix}.s3.bucket_name");
        let current = target
            .get_value(&bucket_path)
            .cloned()
            .unwrap_or(Value::Unset);
        if !current.is_unset() && current != target_default(target, &bucket_path) {
            return Ok(());
        }
        let mut buckets = source_value(source, &format!("{old_prefix}.s3.bucketnames")).as_string();
        if buckets.contains(',') {
            return Err(format!(
                "{old_prefix}.s3.bucketnames: multiple bucket names cannot be converted, please provide only a single bucket name"
            ));
        }
        if buckets.is_empty() {
            let raw = source_value(source, &format!("{old_prefix}.s3.s3")).as_string();
            if let Ok(url) = url::Url::parse(&raw) {
                buckets = url.path().trim_start_matches('/').to_string();
            }
        }
        if buckets.is_empty() {
            return Ok(());
        }
        target.set_value(&bucket_path, Value::String(buckets))
    }
}

pub fn set_old_default_explicitly(
    path: &'static str,
) -> impl Fn(&mut dyn Parameters, &mut dyn Parameters) -> Result<(), String> {
    set_old_default_with_new_path_explicitly(path, path)
}

pub fn set_old_default_with_new_path_explicitly(
    old_path: &'static str,
    new_path: &'static str,
) -> impl Fn(&mut dyn Parameters, &mut dyn Parameters) -> Result<(), String> {
    move |source, target| {
        let value = source.get_value(old_path).cloned()?;
        let old_default = source_default(source, old_path);
        if value.is_unset() || value == old_default {
            target.set_value(new_path, old_default)?;
            target.set_default_value(new_path, Value::Unset)?;
            return Ok(());
        }
        Ok(())
    }
}
