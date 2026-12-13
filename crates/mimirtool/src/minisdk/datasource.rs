//! Ported from github.com/grafana/mimir/pkg/mimirtool/minisdk/datasource.go.

use serde::{Deserialize, Deserializer, Serialize, Serializer};

pub(crate) fn null_to_default<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de> + Default,
{
    Ok(Option::<T>::deserialize(deserializer)?.unwrap_or_default())
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Datasource {
    pub uid: String,
    pub datasource_type: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DatasourceRef {
    pub datasource_type: String,
    pub uid: String,
    pub legacy_name: String,
}

impl Serialize for DatasourceRef {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        if !self.legacy_name.is_empty() {
            return serializer.serialize_str(&self.legacy_name);
        }
        use serde::ser::SerializeStruct;
        let mut state = serializer.serialize_struct("DatasourceRef", 2)?;
        state.serialize_field("type", &self.datasource_type)?;
        state.serialize_field("UID", &self.uid)?;
        state.end()
    }
}

impl<'de> Deserialize<'de> for DatasourceRef {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Repr {
            Legacy(String),
            Full {
                #[serde(default, rename = "type")]
                datasource_type: String,
                #[serde(default, alias = "uid")]
                #[allow(non_snake_case)]
                UID: String,
            },
        }
        match Repr::deserialize(deserializer)? {
            Repr::Legacy(legacy_name) => Ok(Self {
                legacy_name,
                ..Self::default()
            }),
            Repr::Full {
                datasource_type,
                UID,
            } => Ok(Self {
                datasource_type,
                uid: UID,
                legacy_name: String::new(),
            }),
        }
    }
}
