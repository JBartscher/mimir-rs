//! Namespace protection helpers.
//!
//! Ported from github.com/grafana/mimir/pkg/ruler/namespace_protection.go.

use std::collections::{BTreeMap, HashSet};

use http::HeaderMap;

pub const OVERRIDE_PROTECTION_HEADER: &str = "X-Mimir-Ruler-Override-Namespace-Protection";
pub const PROTECTED_NAMESPACES_HEADER: &str = "X-Mimir-Ruler-Protected-Namespaces";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NamespaceProtectionError {
    NoProtectionOverrideHeader,
    NamespaceTargetNotMatch,
}

impl std::fmt::Display for NamespaceProtectionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NoProtectionOverrideHeader => f.write_str("no protection override header"),
            Self::NamespaceTargetNotMatch => f.write_str("namespace does not match target"),
        }
    }
}

impl std::error::Error for NamespaceProtectionError {}

pub fn is_namespace_protected(protected: &[String], namespace: &str) -> bool {
    protected.iter().any(|candidate| candidate == namespace)
}

pub fn protected_namespaces_header_from_string(namespace: &str) -> BTreeMap<String, Vec<String>> {
    BTreeMap::from([(
        PROTECTED_NAMESPACES_HEADER.to_string(),
        vec![namespace.to_string()],
    )])
}

pub fn protected_namespaces_header_from_set(
    namespaces: &HashSet<String>,
) -> BTreeMap<String, Vec<String>> {
    if namespaces.is_empty() {
        return BTreeMap::new();
    }
    let mut namespaces: Vec<String> = namespaces.iter().cloned().collect();
    namespaces.sort();
    BTreeMap::from([(PROTECTED_NAMESPACES_HEADER.to_string(), namespaces)])
}

pub fn allow_protection_override(
    headers: &HeaderMap,
    namespace: &str,
) -> Result<(), NamespaceProtectionError> {
    let Some(value) = headers
        .get(OVERRIDE_PROTECTION_HEADER)
        .and_then(|value| value.to_str().ok())
    else {
        return Err(NamespaceProtectionError::NoProtectionOverrideHeader);
    };
    if value.is_empty() {
        return Err(NamespaceProtectionError::NoProtectionOverrideHeader);
    }
    if value.split(',').any(|candidate| candidate == namespace) {
        Ok(())
    } else {
        Err(NamespaceProtectionError::NamespaceTargetNotMatch)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Upstream: pkg/ruler/namespace_protection_test.go::Test_IsNamespaceProtected
    #[test]
    fn is_namespace_protected_matches_exact_namespace() {
        let protected = vec!["namespace1".to_string(), "namespace2".to_string()];
        assert!(is_namespace_protected(&protected, "namespace1"));
        assert!(!is_namespace_protected(&protected, "namespace3"));
        assert!(!is_namespace_protected(&[], "namespace1"));
    }

    // Upstream: pkg/ruler/namespace_protection_test.go::Test_ProtectedNamespacesHeaderFromString
    #[test]
    fn header_from_string_matches_upstream_shape() {
        let header = protected_namespaces_header_from_string("namespace1");
        assert_eq!(
            header.get(PROTECTED_NAMESPACES_HEADER),
            Some(&vec!["namespace1".to_string()])
        );
    }

    // Upstream: pkg/ruler/namespace_protection_test.go::Test_ProtectedNamespacesHeaderFromSet
    #[test]
    fn header_from_set_is_sorted_and_empty_is_omitted() {
        let set = HashSet::from(["namespace2".into(), "namespace1".into()]);
        let header = protected_namespaces_header_from_set(&set);
        assert_eq!(
            header.get(PROTECTED_NAMESPACES_HEADER),
            Some(&vec!["namespace1".into(), "namespace2".into()])
        );
        assert!(protected_namespaces_header_from_set(&HashSet::new()).is_empty());
    }

    // Upstream: pkg/ruler/namespace_protection_test.go::Test_AllowProtectionOverride
    #[test]
    fn allow_protection_override_matches_upstream_cases() {
        let mut headers = HeaderMap::new();
        assert_eq!(
            allow_protection_override(&headers, "namespace1"),
            Err(NamespaceProtectionError::NoProtectionOverrideHeader)
        );
        headers.insert(
            OVERRIDE_PROTECTION_HEADER,
            "namespace1".parse().unwrap_or_else(|_| unreachable!()),
        );
        assert_eq!(allow_protection_override(&headers, "namespace1"), Ok(()));
        assert_eq!(
            allow_protection_override(&headers, "namespace2"),
            Err(NamespaceProtectionError::NamespaceTargetNotMatch)
        );
        headers.insert(
            OVERRIDE_PROTECTION_HEADER,
            "".parse().unwrap_or_else(|_| unreachable!()),
        );
        assert_eq!(
            allow_protection_override(&headers, "namespace1"),
            Err(NamespaceProtectionError::NoProtectionOverrideHeader)
        );
    }
}
