//! Ported from github.com/grafana/mimir/pkg/mimirtool/config/parameters.go.

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ConfigDescriptor {
    pub name: String,
    pub description: String,
    pub category: String,
    pub default_value: String,
}
