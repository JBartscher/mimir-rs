//! Ported from github.com/grafana/mimir/pkg/ruler/namespace_protection_test.go.

use std::collections::HashSet;

use http::HeaderMap;
use http::HeaderValue;

use crate::query_utils::{
    allow_protection_override, is_namespace_protected, protected_namespaces_header_from_set,
    protected_namespaces_header_from_string, NamespaceProtectionError, OVERRIDE_PROTECTION_HEADER,
    PROTECTED_NAMESPACES_HEADER,
};

// Upstream: pkg/ruler/namespace_protection_test.go::Test_IsNamespaceProtected
#[test]
fn test_is_namespace_protected() {
    let protected = vec!["namespace1".to_string(), "namespace2".to_string()];
    assert!(is_namespace_protected(&protected, "namespace1"));
    assert!(!is_namespace_protected(&protected, "namespace3"));
    assert!(!is_namespace_protected(&[], "namespace1"));
}

// Upstream: pkg/ruler/namespace_protection_test.go::Test_ProtectedNamespacesHeaderFromString
#[test]
fn test_protected_namespaces_header_from_string() {
    let header = protected_namespaces_header_from_string("namespace1");
    assert_eq!(
        header.get(PROTECTED_NAMESPACES_HEADER),
        Some(&vec!["namespace1".into()])
    );
}

// Upstream: pkg/ruler/namespace_protection_test.go::Test_ProtectedNamespacesHeaderFromSet
#[test]
fn test_protected_namespaces_header_from_set() {
    let header = protected_namespaces_header_from_set(&HashSet::from(["namespace1".into()]));
    assert_eq!(
        header.get(PROTECTED_NAMESPACES_HEADER),
        Some(&vec!["namespace1".into()])
    );

    let header = protected_namespaces_header_from_set(&HashSet::from([
        "namespace1".into(),
        "namespace2".into(),
    ]));
    assert_eq!(
        header.get(PROTECTED_NAMESPACES_HEADER),
        Some(&vec!["namespace1".into(), "namespace2".into()])
    );
    assert!(protected_namespaces_header_from_set(&HashSet::new()).is_empty());
}

// Upstream: pkg/ruler/namespace_protection_test.go::Test_AllowProtectionOverride
#[test]
fn test_allow_protection_override() {
    let mut headers = HeaderMap::new();
    assert_eq!(
        allow_protection_override(&headers, "namespace1"),
        Err(NamespaceProtectionError::NoProtectionOverrideHeader)
    );
    headers.insert(
        OVERRIDE_PROTECTION_HEADER,
        HeaderValue::from_static("namespace1"),
    );
    assert_eq!(allow_protection_override(&headers, "namespace1"), Ok(()));
    assert_eq!(
        allow_protection_override(&headers, "namespace2"),
        Err(NamespaceProtectionError::NamespaceTargetNotMatch)
    );
    headers.insert(OVERRIDE_PROTECTION_HEADER, HeaderValue::from_static(""));
    assert_eq!(
        allow_protection_override(&headers, "namespace1"),
        Err(NamespaceProtectionError::NoProtectionOverrideHeader)
    );
}
