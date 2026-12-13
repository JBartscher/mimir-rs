//! Ported from github.com/grafana/mimir/pkg/mimirtool/config/mapping.go.

use serde_yaml::Value as YamlValue;

use super::inspect::InspectedEntry;
use super::value::Value;

pub trait Parameters {
    fn delete(&mut self, path: &str) -> Result<(), String>;
    fn get_flag(&self, path: &str) -> Result<String, String>;
    fn get_value(&self, path: &str) -> Result<&Value, String>;
    fn must_get_value(&self, path: &str) -> &Value;
    fn set_value(&mut self, path: &str, value: Value) -> Result<(), String>;
    fn get_default_value(&self, path: &str) -> Result<&Value, String>;
    fn must_get_default_value(&self, path: &str) -> &Value;
    fn set_default_value(&mut self, path: &str, value: Value) -> Result<(), String>;
    fn walk(&self) -> Vec<(String, Value)>;
    fn walk_defaults(&self) -> Vec<(String, Value)>;
}

impl Parameters for InspectedEntry {
    fn delete(&mut self, path: &str) -> Result<(), String> {
        InspectedEntry::delete(self, path)
    }

    fn get_flag(&self, path: &str) -> Result<String, String> {
        InspectedEntry::get_flag(self, path)
    }

    fn get_value(&self, path: &str) -> Result<&Value, String> {
        InspectedEntry::get_value(self, path)
    }

    fn must_get_value(&self, path: &str) -> &Value {
        InspectedEntry::must_get_value(self, path)
    }

    fn set_value(&mut self, path: &str, value: Value) -> Result<(), String> {
        InspectedEntry::set_value(self, path, value)
    }

    fn get_default_value(&self, path: &str) -> Result<&Value, String> {
        InspectedEntry::get_default_value(self, path)
    }

    fn must_get_default_value(&self, path: &str) -> &Value {
        InspectedEntry::must_get_default_value(self, path)
    }

    fn set_default_value(&mut self, path: &str, value: Value) -> Result<(), String> {
        InspectedEntry::set_default_value(self, path, value)
    }

    fn walk(&self) -> Vec<(String, Value)> {
        InspectedEntry::walk(self)
    }

    fn walk_defaults(&self) -> Vec<(String, Value)> {
        InspectedEntry::walk_defaults(self)
    }
}

/// A wrapper that maps values to defaults, matching Go's defaultValueInspectedEntry.
pub struct DefaultsView<T>(pub T);

impl<T: Parameters> Parameters for DefaultsView<T> {
    fn delete(&mut self, path: &str) -> Result<(), String> {
        self.0.delete(path)
    }

    fn get_flag(&self, path: &str) -> Result<String, String> {
        self.0.get_flag(path)
    }

    fn get_value(&self, path: &str) -> Result<&Value, String> {
        self.0.get_default_value(path)
    }

    fn must_get_value(&self, path: &str) -> &Value {
        self.0.must_get_default_value(path)
    }

    fn set_value(&mut self, path: &str, value: Value) -> Result<(), String> {
        self.0.set_default_value(path, value)
    }

    fn get_default_value(&self, path: &str) -> Result<&Value, String> {
        self.0.get_default_value(path)
    }

    fn must_get_default_value(&self, path: &str) -> &Value {
        self.0.must_get_default_value(path)
    }

    fn set_default_value(&mut self, path: &str, value: Value) -> Result<(), String> {
        self.0.set_default_value(path, value)
    }

    fn walk(&self) -> Vec<(String, Value)> {
        self.0.walk_defaults()
    }

    fn walk_defaults(&self) -> Vec<(String, Value)> {
        self.0.walk_defaults()
    }
}

pub trait Mapper {
    fn do_map(
        &self,
        source: &mut dyn Parameters,
        target: &mut dyn Parameters,
    ) -> Result<(), String>;
}

pub struct BestEffortDirectMapper;

impl Mapper for BestEffortDirectMapper {
    fn do_map(
        &self,
        source: &mut dyn Parameters,
        target: &mut dyn Parameters,
    ) -> Result<(), String> {
        for (path, value) in source.walk() {
            let _ = target.set_value(&path, value);
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
pub enum Mapping {
    Rename(&'static str),
}

impl Mapping {
    fn apply(&self, old_value: &Value) -> (String, Value) {
        match self {
            Mapping::Rename(to) => ((*to).to_string(), old_value.clone()),
        }
    }
}

pub struct PathMapper {
    pub path_mappings: Vec<(&'static str, Mapping)>,
}

impl Mapper for PathMapper {
    fn do_map(
        &self,
        source: &mut dyn Parameters,
        target: &mut dyn Parameters,
    ) -> Result<(), String> {
        let mut errors = Vec::new();
        for (path, mapping) in &self.path_mappings {
            match source.get_value(path) {
                Ok(old_value) => {
                    let (new_path, new_value) = mapping.apply(old_value);
                    if let Err(err) = target.set_value(&new_path, new_value) {
                        errors.push(err);
                    }
                }
                Err(err) => errors.push(err),
            }
        }
        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors.join("; "))
        }
    }
}

pub type RenameMapping = Mapping;

pub struct MultiMapper(pub Vec<Box<dyn Mapper>>);

impl Mapper for MultiMapper {
    fn do_map(
        &self,
        source: &mut dyn Parameters,
        target: &mut dyn Parameters,
    ) -> Result<(), String> {
        let mut errors = Vec::new();
        for mapper in &self.0 {
            if let Err(err) = mapper.do_map(source, target) {
                errors.push(err);
            }
        }
        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors.join("; "))
        }
    }
}

pub struct MapperFn<F>(pub F);

impl<F> Mapper for MapperFn<F>
where
    F: Fn(&mut dyn Parameters, &mut dyn Parameters) -> Result<(), String>,
{
    fn do_map(
        &self,
        source: &mut dyn Parameters,
        target: &mut dyn Parameters,
    ) -> Result<(), String> {
        (self.0)(source, target)
    }
}

pub fn rename_mapping(to: &'static str) -> Mapping {
    Mapping::Rename(to)
}

pub fn remap_yaml(value: &mut YamlValue, mapping: &[(&str, &str)]) {
    for (from, to) in mapping {
        if let Some(old) = take_path(value, from) {
            set_path(value, to, old);
        }
    }
}

fn take_path(value: &mut YamlValue, path: &str) -> Option<YamlValue> {
    let mut current = value;
    let mut parts = path.split('.').peekable();
    while let Some(part) = parts.next() {
        if parts.peek().is_none() {
            return current
                .as_mapping_mut()?
                .remove(YamlValue::String(part.to_string()));
        }
        current = current
            .as_mapping_mut()?
            .get_mut(YamlValue::String(part.to_string()))?;
    }
    None
}

fn set_path(value: &mut YamlValue, path: &str, new_value: YamlValue) {
    let mut current = value;
    let parts: Vec<&str> = path.split('.').collect();
    for part in &parts[..parts.len() - 1] {
        let mapping = current.as_mapping_mut();
        let Some(mapping) = mapping else { return };
        current = mapping
            .entry(YamlValue::String((*part).to_string()))
            .or_insert_with(|| YamlValue::Mapping(Default::default()));
    }
    if let Some(mapping) = current.as_mapping_mut() {
        mapping.insert(
            YamlValue::String(parts[parts.len() - 1].to_string()),
            new_value,
        );
    }
}
