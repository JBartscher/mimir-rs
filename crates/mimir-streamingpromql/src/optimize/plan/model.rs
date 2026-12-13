//! Internal plan abstractions for the optimize/plan ports.
//!
//! Upstream planning nodes are protobuf-backed interfaces. The planning crate is not
//! populated yet, so the optimization passes operate on this compact owned tree and
//! can be adapted to the final planning API later.

use std::fmt;

pub use crate::types::data::QueryTimeRange;

pub const METRIC_NAME_LABEL: &str = "__name__";
pub const BUCKET_LABEL: &str = "le";

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct QueryPlanVersion(pub u64);

impl QueryPlanVersion {
    pub const ZERO: Self = Self(0);
    pub const V1: Self = Self(1);
    pub const V2: Self = Self(2);
    pub const V3: Self = Self(3);
    pub const V4: Self = Self(4);
    pub const V5: Self = Self(5);
    pub const V6: Self = Self(6);
    pub const V7: Self = Self(7);
    pub const V8: Self = Self(8);
    pub const V9: Self = Self(9);
    pub const V10: Self = Self(10);
    pub const V11: Self = Self(11);
    pub const V12: Self = Self(12);
    pub const V13: Self = Self(13);
    pub const V14: Self = Self(14);
    pub const V15: Self = Self(15);
    pub const V16: Self = Self(16);
    pub const V17: Self = Self(17);
    pub const V18: Self = Self(18);
    pub const V19: Self = Self(19);
    pub const V20: Self = Self(20);
    pub const V21: Self = Self(21);
}

impl fmt::Display for QueryPlanVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

pub const MAXIMUM_SUPPORTED_QUERY_PLAN_VERSION: QueryPlanVersion = QueryPlanVersion::V21;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum MatcherType {
    Equal,
    NotEqual,
    Regexp,
    NotRegexp,
}

impl MatcherType {
    pub fn operator_symbol(self) -> &'static str {
        match self {
            Self::Equal => "=",
            Self::NotEqual => "!=",
            Self::Regexp => "=~",
            Self::NotRegexp => "!~",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct LabelMatcher {
    pub name: String,
    pub match_type: MatcherType,
    pub value: String,
}

impl LabelMatcher {
    pub fn new(name: impl Into<String>, match_type: MatcherType, value: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            match_type,
            value: value.into(),
        }
    }

    pub fn equal(&self, other: &Self) -> bool {
        self.name == other.name && self.match_type == other.match_type && self.value == other.value
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SubsetMatchers {
    pub filter: Vec<LabelMatcher>,
    pub all_matchers: Vec<LabelMatcher>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RangeParams {
    pub is_set: bool,
    pub range_ms: i64,
    pub offset_ms: i64,
    pub has_timestamp: bool,
    pub timestamp_ms: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QueryParameters {
    pub original_expression: String,
    pub time_range: QueryTimeRange,
    pub enable_delayed_name_removal: bool,
    pub lookback_delta_ms: i64,
    pub cache_disabled: bool,
}

impl Default for QueryParameters {
    fn default() -> Self {
        Self {
            original_expression: String::new(),
            time_range: QueryTimeRange::new_instant(0),
            enable_delayed_name_removal: false,
            lookback_delta_ms: 0,
            cache_disabled: false,
        }
    }
}

#[derive(Clone, Debug)]
pub struct QueryPlan {
    pub root: PlanNode,
    pub parameters: QueryParameters,
    pub version: QueryPlanVersion,
}

impl QueryPlan {
    pub fn new(root: PlanNode, parameters: QueryParameters) -> Self {
        Self {
            root,
            parameters,
            version: QueryPlanVersion::ZERO,
        }
    }

    pub fn determine_plan_version(&mut self) {
        self.version = self
            .root
            .minimum_required_plan_version(&self.parameters.time_range);
    }
}

pub trait QueryPlanOptimizationPass {
    fn name(&self) -> &str;
    fn apply(
        &mut self,
        plan: QueryPlan,
        maximum_supported_query_plan_version: QueryPlanVersion,
    ) -> Result<QueryPlan, String>;
}

pub use super::node::BinaryExpressionHints;
pub use super::node::PlanNode;
