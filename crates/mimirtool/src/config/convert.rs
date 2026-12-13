//! Ported from github.com/grafana/mimir/pkg/mimirtool/config/convert.go.

use anyhow::Result;

use super::cortex::{cortex_to_mimir_mapper, REMOVED_PARAMETERS};
use super::gem::gem_170_to_gem_mapper;
use super::inspect::{
    default_cortex_config, default_gem_170_config, default_gem_config, default_mimir_config,
    InspectedEntry, NOT_IN_YAML,
};
use super::mapping::{DefaultsView, Mapper, Parameters};
use super::value::Value;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ChangedDefault {
    pub path: String,
    pub old_default: String,
    pub new_default: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PrunedDefault {
    pub path: String,
    pub value: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ConversionNotices {
    pub removed_cli_flags: Vec<String>,
    pub removed_parameters: Vec<String>,
    pub changed_defaults: Vec<ChangedDefault>,
    pub skipped_changed_defaults: Vec<ChangedDefault>,
    pub pruned_defaults: Vec<PrunedDefault>,
}

#[derive(Clone, Debug, Default)]
pub struct ConvertConfig {
    pub gem: bool,
    pub yaml_file: String,
    pub flags_file: String,
    pub output_yaml: bool,
    pub output_flags: bool,
    pub update_defaults: bool,
    pub include_defaults: bool,
}

pub fn convert(config: &ConvertConfig) -> Result<(Option<String>, Option<String>)> {
    let contents = std::fs::read(&config.yaml_file).unwrap_or_default();
    let flags = std::fs::read_to_string(&config.flags_file)
        .unwrap_or_default()
        .lines()
        .filter(|line| !line.is_empty())
        .map(str::to_string)
        .collect::<Vec<_>>();
    let (yaml, flags, _) = convert_bytes(
        &contents,
        &flags,
        config.gem,
        config.update_defaults,
        config.include_defaults,
    )?;
    Ok((
        Some(yaml),
        Some(flags.join(
            "
",
        )),
    ))
}

pub fn convert_bytes(
    contents: &[u8],
    flags: &[String],
    gem: bool,
    use_new_defaults: bool,
    show_defaults: bool,
) -> Result<(String, Vec<String>, ConversionNotices)> {
    let (source_factory, target_factory, mapper) = if gem {
        (
            default_gem_170_config as fn() -> InspectedEntry,
            default_gem_config as fn() -> InspectedEntry,
            gem_170_to_gem_mapper(),
        )
    } else {
        (
            default_cortex_config as fn() -> InspectedEntry,
            default_mimir_config as fn() -> InspectedEntry,
            cortex_to_mimir_mapper(),
        )
    };
    convert_with(
        contents,
        flags,
        &mapper,
        source_factory,
        target_factory,
        use_new_defaults,
        show_defaults,
    )
}

pub fn convert_with(
    contents: &[u8],
    flags: &[String],
    mapper: &dyn Mapper,
    source_factory: fn() -> InspectedEntry,
    target_factory: fn() -> InspectedEntry,
    use_new_defaults: bool,
    show_defaults: bool,
) -> Result<(String, Vec<String>, ConversionNotices)> {
    let mut notices = ConversionNotices::default();
    let (removed_paths, removed_flags) =
        report_deleted_flags_for_conversion(contents, flags, source_factory)?;
    notices.removed_parameters = removed_paths;
    notices.removed_cli_flags = removed_flags;

    let mut source = source_factory();
    let mut target = target_factory();
    if !contents.is_empty() {
        let yaml: serde_yaml::Value = serde_yaml::from_slice(contents).map_err(|err| {
            anyhow::anyhow!("could not unmarshal old Cortex configuration file: {err}")
        })?;
        source.unmarshal_yaml_value(&yaml).map_err(|err| {
            anyhow::anyhow!("could not unmarshal old Cortex configuration file: {err}")
        })?;
    }
    add_flags(&mut source, flags)
        .map_err(|err| anyhow::anyhow!("could not parse provided flags: {err}"))?;
    mapper
        .do_map(&mut source, &mut target)
        .map_err(|err| anyhow::anyhow!("could not map old config to new config: {err}"))?;

    let mut source_defaults = DefaultsView(source_factory());
    let mut mapped_defaults = DefaultsView(target_factory());
    mapper
        .do_map(&mut source_defaults, &mut mapped_defaults)
        .map_err(|err| anyhow::anyhow!("could not prune defaults in new config: {err}"))?;

    let changed = report_changed_defaults(&target, &mapped_defaults);
    let (changed_defaults, skipped_defaults) =
        change_defaults(&mut target, &changed, use_new_defaults)?;
    notices.changed_defaults = changed_defaults;
    notices.skipped_changed_defaults = skipped_defaults;

    if show_defaults {
        change_nils_to_defaults(&mut target)?;
    }

    let mut new_flags = Vec::new();
    if contents.is_empty() {
        new_flags = extract_flags(&mut target, None)?;
    } else if !flags.is_empty() {
        new_flags =
            extract_input_flags(&mut target, flags, mapper, source_factory, target_factory)?;
    }

    let yaml = target.marshal_yaml_string().map_err(anyhow::Error::msg)?;
    let _ = &mapped_defaults;
    let _ = show_defaults;
    Ok((yaml, new_flags, notices))
}

fn add_flags(entry: &mut InspectedEntry, flags: &[String]) -> Result<()> {
    for flag in flags {
        let flag = flag.trim().trim_start_matches('-');
        if flag.is_empty() {
            continue;
        }
        let (name, value) = flag.split_once('=').unwrap_or((flag, "true"));
        let mut found = false;
        for (path, _) in entry.walk() {
            if entry.get_flag(&path).ok().as_deref() == Some(name) {
                let parsed = parse_flag_value(entry, &path, value)?;
                entry
                    .set_value(&path, parsed)
                    .map_err(|err| anyhow::anyhow!(err))?;
                found = true;
                break;
            }
        }
        if !found {
            return Err(anyhow::anyhow!("flag provided but not defined: -{name}"));
        }
    }
    Ok(())
}

fn parse_flag_value(entry: &InspectedEntry, path: &str, raw: &str) -> Result<Value> {
    let field = entry
        .find(path)
        .ok_or_else(|| anyhow::anyhow!("unknown parameter {path}"))?;
    match field.field_type.as_str() {
        "string" => Ok(Value::String(raw.to_string())),
        "url" => Ok(Value::Url(raw.to_string())),
        "time" => Ok(Value::Time(raw.to_string())),
        "boolean" => match raw {
            "true" => Ok(Value::Bool(true)),
            "false" => Ok(Value::Bool(false)),
            _ => Err(anyhow::anyhow!(
                "invalid boolean value {raw:?} for -{name}={raw}",
                name = field.field_flag
            )),
        },
        "int" => raw
            .parse::<i64>()
            .map(Value::Int)
            .map_err(|err| anyhow::anyhow!("invalid int value {raw:?}: {err}")),
        "float" => raw
            .parse::<f64>()
            .map(Value::Float)
            .map_err(|err| anyhow::anyhow!("invalid float value {raw:?}: {err}")),
        "duration" => mimir_config::parse_go_duration(raw)
            .map(Value::Duration)
            .map_err(|err| anyhow::anyhow!(err)),
        "list of strings" => Ok(Value::StringList(if raw.is_empty() {
            Vec::new()
        } else {
            raw.split(',').map(str::to_string).collect()
        })),
        "list of durations" => {
            let mut values = Vec::new();
            if !raw.is_empty() {
                for item in raw.split(',') {
                    values.push(
                        mimir_config::parse_go_duration(item)
                            .map_err(|err| anyhow::anyhow!(err))?,
                    );
                }
            }
            Ok(Value::DurationList(values))
        }
        _ => {
            let yaml = serde_yaml::from_str::<serde_yaml::Value>(raw)
                .unwrap_or_else(|_| serde_yaml::Value::String(raw.to_string()));
            field
                .decode_value(&yaml)
                .map_err(|err| anyhow::anyhow!(err))
        }
    }
}

fn report_deleted_flags_for_conversion(
    contents: &[u8],
    flags: &[String],
    source_factory: fn() -> InspectedEntry,
) -> Result<(Vec<String>, Vec<String>)> {
    let mut removed_paths = Vec::new();
    let mut source = source_factory();
    if !contents.is_empty() {
        let yaml: serde_yaml::Value = serde_yaml::from_slice(contents).map_err(|err| {
            anyhow::anyhow!("could not unmarshal Cortex configuration file: {err}")
        })?;
        source.unmarshal_yaml_value(&yaml).map_err(|err| {
            anyhow::anyhow!("could not unmarshal Cortex configuration file: {err}")
        })?;
    }
    for path in REMOVED_PARAMETERS {
        if !source
            .get_value(path)
            .map(|value| value.is_unset())
            .unwrap_or(true)
        {
            removed_paths.push((*path).to_string());
        }
    }

    let mut source = source_factory();
    add_flags(&mut source, flags)?;
    let mut removed_flags = Vec::new();
    for path in REMOVED_PARAMETERS {
        if !source
            .get_value(path)
            .map(|value| value.is_unset())
            .unwrap_or(true)
        {
            if let Ok(flag) = source.get_flag(path) {
                if !flag.is_empty() {
                    removed_flags.push(flag);
                }
            }
        }
    }
    let provided = parse_flag_names(flags);
    for flag in super::cortex_tables::REMOVED_CLI_OPTIONS {
        if provided.contains(*flag) {
            removed_flags.push((*flag).to_string());
        }
    }
    Ok((removed_paths, removed_flags))
}

fn parse_flag_names(flags: &[String]) -> std::collections::BTreeSet<String> {
    flags
        .iter()
        .filter_map(|flag| {
            let flag = flag.trim().trim_start_matches('-');
            let name = flag.split('=').next().unwrap_or(flag);
            let name = name.split(' ').next().unwrap_or(name);
            if name.is_empty() {
                None
            } else {
                Some(name.to_string())
            }
        })
        .collect()
}

fn report_changed_defaults(
    target: &InspectedEntry,
    source_defaults: &dyn Parameters,
) -> Vec<ChangedDefault> {
    let mut changed = Vec::new();
    for (path, _) in target.walk() {
        let Ok(old_default) = source_defaults.get_default_value(&path) else {
            continue;
        };
        let new_default = target
            .get_default_value(&path)
            .cloned()
            .unwrap_or(Value::Unset);
        if old_default != &new_default {
            changed.push(ChangedDefault {
                path,
                old_default: old_default.to_string(),
                new_default: new_default.to_string(),
            });
        }
    }
    changed
}

fn change_defaults(
    target: &mut InspectedEntry,
    changed: &[ChangedDefault],
    use_new_defaults: bool,
) -> Result<(Vec<ChangedDefault>, Vec<ChangedDefault>)> {
    let mut changed_defaults = Vec::new();
    let mut skipped = Vec::new();
    for default in changed {
        let current = target
            .get_value(&default.path)
            .cloned()
            .unwrap_or(Value::Unset);
        if current.is_unset() {
            changed_defaults.push(default.clone());
        } else if use_new_defaults && current.to_string() == default.old_default {
            let new_value = default_value_from_string(&default.new_default);
            target
                .set_value(&default.path, new_value)
                .map_err(|err| anyhow::anyhow!(err))?;
            changed_defaults.push(default.clone());
        } else {
            skipped.push(default.clone());
        }
    }
    Ok((changed_defaults, skipped))
}

fn default_value_from_string(raw: &str) -> Value {
    if raw == "<nil>" {
        return Value::Unset;
    }
    if let Ok(value) = raw.parse::<i64>() {
        return Value::Int(value);
    }
    if let Ok(value) = raw.parse::<f64>() {
        return Value::Float(value);
    }
    match raw {
        "true" => Value::Bool(true),
        "false" => Value::Bool(false),
        _ => Value::String(raw.to_string()),
    }
}

fn change_nils_to_defaults(target: &mut InspectedEntry) -> Result<()> {
    let paths = target
        .walk()
        .into_iter()
        .map(|(path, _)| path)
        .collect::<Vec<_>>();
    for path in paths {
        if target
            .get_value(&path)
            .map(|value| value.is_unset())
            .unwrap_or(false)
        {
            let value = target
                .get_default_value(&path)
                .cloned()
                .unwrap_or(Value::Unset);
            target
                .set_value(&path, value)
                .map_err(|err| anyhow::anyhow!(err))?;
        }
    }
    Ok(())
}

fn extract_flags(
    target: &mut InspectedEntry,
    only_paths: Option<&std::collections::BTreeSet<String>>,
) -> Result<Vec<String>> {
    let mut flags = Vec::new();
    let mut delete = Vec::new();
    for (path, value) in target.walk() {
        if value.is_unset() {
            continue;
        }
        if let Some(paths) = only_paths {
            if !paths.contains(&path) {
                continue;
            }
        }
        if let Ok(flag) = target.get_flag(&path) {
            if !flag.is_empty() {
                flags.push(format!("-{flag}={value}"));
                delete.push(path);
            }
        }
    }
    for path in delete {
        let _ = target.delete(&path);
    }
    flags.sort();
    Ok(flags)
}

fn extract_input_flags(
    target: &mut InspectedEntry,
    input_flags: &[String],
    mapper: &dyn Mapper,
    source_factory: fn() -> InspectedEntry,
    target_factory: fn() -> InspectedEntry,
) -> Result<Vec<String>> {
    let paths = map_old_flags_to_new_paths(input_flags, mapper, source_factory, target_factory)?;
    extract_flags(target, Some(&paths))
}

fn map_old_flags_to_new_paths(
    flags: &[String],
    mapper: &dyn Mapper,
    source_factory: fn() -> InspectedEntry,
    target_factory: fn() -> InspectedEntry,
) -> Result<std::collections::BTreeSet<String>> {
    let mut source = source_factory();
    add_flags(&mut source, flags)?;
    let provided = parse_flag_names(flags);
    let paths = source
        .walk()
        .into_iter()
        .map(|(path, _)| path)
        .collect::<Vec<_>>();
    for path in paths {
        let flag = source.get_flag(&path).unwrap_or_default();
        if !provided.contains(&flag) {
            let _ = source.delete(&path);
        }
    }
    let mut target = target_factory();
    let target_paths = target
        .walk()
        .into_iter()
        .map(|(path, _)| path)
        .collect::<Vec<_>>();
    for path in target_paths {
        let _ = target.set_value(&path, Value::Unset);
    }
    let _ = mapper.do_map(&mut source, &mut target);
    Ok(target
        .walk()
        .into_iter()
        .filter(|(_, value)| !value.is_unset())
        .map(|(path, _)| path)
        .collect())
}

pub fn report_deleted_flags(
    contents: &[u8],
    flags: &[String],
    source_factory: fn() -> InspectedEntry,
) -> Result<(Vec<String>, Vec<String>), String> {
    report_deleted_flags_for_conversion(contents, flags, source_factory)
        .map_err(|err| err.to_string())
}

pub fn changed_cortex_defaults() -> Vec<(&'static str, &'static str, &'static str)> {
    crate::config::cortex::CHANGED_PARAMETERS.to_vec()
}

pub fn changed_gem_defaults() -> Vec<(&'static str, &'static str, &'static str)> {
    crate::config::gem::CHANGED_PARAMETERS.to_vec()
}

pub fn not_in_yaml() -> &'static str {
    NOT_IN_YAML
}
