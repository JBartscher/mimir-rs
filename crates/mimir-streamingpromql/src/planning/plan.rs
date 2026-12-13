//! Query plan encoding, decoding, and printing.
//!
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/planning/plan.go

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use mimir_proto::streamingpromqlpb::{core as pb, planning as planpb};

use crate::types::QueryTimeRange;

use super::node::{
    children_iter, node_key, Node, NodeType, QueryParameters, QueryPlanEncodingOptions,
    QueryPlanVersion, MAXIMUM_SUPPORTED_QUERY_PLAN_VERSION, QUERY_PLAN_VERSION_ZERO,
};

pub struct QueryPlan {
    pub root: Option<Box<dyn Node>>,
    pub parameters: Option<QueryParameters>,
    pub version: QueryPlanVersion,
}

impl Default for QueryPlan {
    fn default() -> Self {
        Self {
            root: None,
            parameters: None,
            version: QUERY_PLAN_VERSION_ZERO,
        }
    }
}

pub fn default_query_plan_encoding_options() -> QueryPlanEncodingOptions {
    QueryPlanEncodingOptions {
        include_descriptions: false,
        include_details: true,
        include_node_id: true,
    }
}

impl QueryPlan {
    pub fn to_encoded_plan(
        &self,
        options: QueryPlanEncodingOptions,
        nodes: &[&dyn Node],
    ) -> Result<(planpb::EncodedQueryPlan, Vec<i64>), String> {
        let parameters = self
            .parameters
            .as_ref()
            .ok_or_else(|| "query plan parameters are required".to_string())?;
        let mut encoded = planpb::EncodedQueryPlan {
            time_range: parameters.time_range.encode(),
            nodes: Vec::new(),
            root_node: 0,
            original_expression: parameters.original_expression.clone(),
            enable_delayed_name_removal: parameters.enable_delayed_name_removal,
            version: self.version.0,
            lookback_delta: mimir_proto::well_known::GoDuration(
                i64::try_from(parameters.lookback_delta.as_nanos()).unwrap_or(i64::MAX),
            ),
            cache_disabled: parameters.cache_disabled,
            explain: parameters.explain.clone(),
        };
        let mut encoder = QueryPlanEncoder {
            nodes: Vec::new(),
            nodes_to_index: HashMap::new(),
            options,
        };
        let mut indices = Vec::new();
        if nodes.is_empty() {
            let root = self
                .root
                .as_deref()
                .ok_or_else(|| "query plan has no root node".to_string())?;
            let idx = encoder.encode_node(root)?;
            encoded.root_node = idx;
            indices.push(idx);
        } else {
            for node in nodes {
                indices.push(encoder.encode_node(*node)?);
            }
        }
        encoded.nodes = encoder.nodes;
        Ok((encoded, indices))
    }

    pub fn determine_plan_version(&mut self) -> Result<(), String> {
        let root = self.root.as_deref().ok_or_else(|| {
            "query plan version can not be determined without a root node".to_string()
        })?;
        let time_range = self
            .parameters
            .as_ref()
            .map(|p| p.time_range)
            .unwrap_or_default();
        self.version = minimum_required_plan_version(root, time_range)?;
        Ok(())
    }

    fn format_plan(&self) -> String {
        let mut printer = PlanPrinter {
            builder: String::new(),
            node_reference_counts: HashMap::new(),
            repeated_nodes_printed_already: HashSet::new(),
            repeated_node_labels: HashMap::new(),
        };
        if let Some(root) = self.root.as_deref() {
            printer.identify_repeated_nodes(root);
            printer.print_node(root, 0, "");
        }
        printer.builder.trim_end_matches('\n').to_string()
    }
}

impl std::fmt::Display for QueryPlan {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.format_plan())
    }
}

pub fn minimum_required_plan_version(
    node: &dyn Node,
    time_range: QueryTimeRange,
) -> Result<QueryPlanVersion, String> {
    let mut max_version = node.minimum_required_plan_version(time_range)?;
    let child_time_range = node.children_time_range(time_range);
    for child in children_iter(node) {
        max_version = max_version.max(minimum_required_plan_version(child, child_time_range)?);
    }
    Ok(max_version)
}

struct QueryPlanEncoder {
    nodes: Vec<planpb::EncodedNode>,
    nodes_to_index: HashMap<usize, i64>,
    options: QueryPlanEncodingOptions,
}

impl QueryPlanEncoder {
    fn encode_node(&mut self, node: &dyn Node) -> Result<i64, String> {
        let key = node_key(node);
        if let Some(idx) = self.nodes_to_index.get(&key) {
            return Ok(*idx);
        }
        let mut encoded = planpb::EncodedNode::default();
        let child_count = node.child_count();
        if child_count > 0 {
            encoded.children = Vec::with_capacity(child_count);
            for idx in 0..child_count {
                let child = node
                    .child(idx)
                    .ok_or_else(|| format!("child index {idx} out of range"))?;
                encoded.children.push(self.encode_node(child)?);
            }
        }
        if self.options.include_details {
            encoded.node_type = node.node_type().as_i32();
            encoded.details = node.to_proto_details()?;
        }
        if self.options.include_descriptions {
            encoded.r#type = node.type_name().to_string();
            encoded.description = node.describe();
            encoded.children_labels = node.children_labels();
        }
        if self.options.include_node_id {
            encoded.node_id = node.get_node_id();
        }
        self.nodes.push(encoded);
        let idx = self.nodes.len() as i64 - 1;
        self.nodes_to_index.insert(key, idx);
        Ok(idx)
    }
}

pub type NodeFactory = fn() -> Box<dyn Node>;

static NODE_FACTORIES: std::sync::LazyLock<std::sync::RwLock<HashMap<NodeType, NodeFactory>>> =
    std::sync::LazyLock::new(|| {
        let mut factories = HashMap::new();
        for factory in crate::planning::core::core_node_factories()
            .into_iter()
            .chain(crate::optimize::plan::remoteexec::node_factories())
            .chain(crate::optimize::plan::commonsubexpressionelimination::planning_nodes::node_factories())
            .chain(crate::optimize::plan::multiaggregation::planning_nodes::node_factories())
            .chain(crate::optimize::plan::splitandcache::planning::node_factories())
            .chain(crate::optimize::plan::rangevectorsplitting::planning::node_factories())
        {
            factories.insert(factory().node_type(), factory);
        }
        std::sync::RwLock::new(factories)
    });

pub fn is_node_factory_registered(node_type: NodeType) -> bool {
    NODE_FACTORIES
        .read()
        .map(|factories| factories.contains_key(&node_type))
        .unwrap_or(false)
}

pub fn register_node_factory(factory: NodeFactory) -> Result<(), String> {
    let node = factory();
    let node_type = node.node_type();
    let mut factories = NODE_FACTORIES
        .write()
        .map_err(|_| "node factory registry lock poisoned".to_string())?;
    if factories.contains_key(&node_type) {
        return Err(format!(
            "RegisterNodeFactory already registered node type {node_type:?}"
        ));
    }
    factories.insert(node_type, factory);
    Ok(())
}

pub fn node_type_name(node: &dyn Node) -> &'static str {
    node.type_name()
}

static MAXIMUM_SUPPORTED_QUERY_PLAN_VERSION_OVERRIDE: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(u64::MAX);

/// Overrides the maximum supported query plan version for tests. Returns the previous value.
pub fn set_maximum_supported_query_plan_version_for_testing(version: u64) -> u64 {
    MAXIMUM_SUPPORTED_QUERY_PLAN_VERSION_OVERRIDE.swap(version, std::sync::atomic::Ordering::SeqCst)
}

pub fn maximum_supported_query_plan_version() -> QueryPlanVersion {
    let override_version =
        MAXIMUM_SUPPORTED_QUERY_PLAN_VERSION_OVERRIDE.load(std::sync::atomic::Ordering::SeqCst);
    if override_version == u64::MAX {
        MAXIMUM_SUPPORTED_QUERY_PLAN_VERSION
    } else {
        QueryPlanVersion(override_version)
    }
}

pub fn decode_nodes(
    encoded: &planpb::EncodedQueryPlan,
    node_indices: &[i64],
) -> Result<Vec<Box<dyn Node>>, String> {
    let maximum_version = maximum_supported_query_plan_version();
    if encoded.version > maximum_version.0 {
        return Err(format!(
            "query plan has version {}, but the maximum supported query plan version is {}",
            encoded.version, maximum_version
        ));
    }
    let mut decoder = QueryPlanDecoder {
        encoded_nodes: &encoded.nodes,
        nodes: std::iter::repeat_with(|| None)
            .take(encoded.nodes.len())
            .collect(),
    };
    let mut nodes = Vec::with_capacity(node_indices.len());
    for idx in node_indices {
        nodes.push(decoder.decode_node(*idx)?);
    }
    Ok(nodes)
}

pub fn decode_parameters(encoded: &planpb::EncodedQueryPlan) -> QueryParameters {
    QueryParameters {
        original_expression: encoded.original_expression.clone(),
        time_range: QueryTimeRange::decode(&encoded.time_range),
        enable_delayed_name_removal: encoded.enable_delayed_name_removal,
        lookback_delta: Duration::from_nanos(encoded.lookback_delta.0.max(0) as u64),
        explain: encoded.explain.clone(),
        cache_disabled: encoded.cache_disabled,
    }
}

struct QueryPlanDecoder<'a> {
    encoded_nodes: &'a [planpb::EncodedNode],
    nodes: Vec<Option<Box<dyn Node>>>,
}

impl QueryPlanDecoder<'_> {
    fn decode_node(&mut self, idx: i64) -> Result<Box<dyn Node>, String> {
        if idx < 0 || idx as usize >= self.nodes.len() {
            return Err(format!(
                "node index {idx} out of range with {} nodes in plan",
                self.nodes.len()
            ));
        }
        if let Some(node) = &self.nodes[idx as usize] {
            return Ok(node.clone_box());
        }
        let encoded = &self.encoded_nodes[idx as usize];
        let mut children = Vec::with_capacity(encoded.children.len());
        for child_idx in &encoded.children {
            children.push(self.decode_node(*child_idx)?);
        }
        let node_type = NodeType::from_i32(encoded.node_type);
        let factory = NODE_FACTORIES
            .read()
            .map_err(|_| "node factory registry lock poisoned".to_string())?
            .get(&node_type)
            .copied()
            .ok_or_else(|| format!("unknown node type: {}", encoded.node_type))?;
        let mut node = factory();
        node.set_node_id(encoded.node_id);
        node.decode_proto_details(&encoded.details)?;
        node.set_children(children)?;
        self.nodes[idx as usize] = Some(node.clone_box());
        Ok(node)
    }
}

struct PlanPrinter {
    builder: String,
    node_reference_counts: HashMap<usize, usize>,
    repeated_nodes_printed_already: HashSet<usize>,
    repeated_node_labels: HashMap<usize, String>,
}

impl PlanPrinter {
    fn identify_repeated_nodes(&mut self, node: &dyn Node) {
        let key = node_key(node);
        let count = self.node_reference_counts.entry(key).or_insert(0);
        if *count > 1 {
            return;
        }
        *count += 1;
        if *count > 1 {
            let next = self.repeated_node_labels.len() + 1;
            self.repeated_node_labels.insert(key, format!("ref#{next}"));
            return;
        }
        for child in children_iter(node) {
            self.identify_repeated_nodes(child);
        }
    }

    fn print_node(&mut self, node: &dyn Node, indent: usize, label: &str) {
        for _ in 0..indent {
            self.builder.push('\t');
        }
        self.builder.push_str("- ");
        if !label.is_empty() {
            self.builder.push_str(label);
            self.builder.push_str(": ");
        }
        let key = node_key(node);
        if let Some(reference) = self.repeated_node_labels.get(&key) {
            self.builder.push_str(reference);
            self.builder.push(' ');
            if self.repeated_nodes_printed_already.contains(&key) {
                self.builder.push_str(node.type_name());
                self.builder.push_str(" ...\n");
                return;
            }
            self.repeated_nodes_printed_already.insert(key);
        }
        self.builder.push_str(node.type_name());
        let description = node.describe();
        if !description.is_empty() {
            self.builder.push_str(": ");
            self.builder.push_str(&description);
        }
        self.builder.push('\n');
        let labels = node.children_labels();
        for (idx, child_label) in labels.iter().enumerate() {
            if let Some(child) = node.child(idx) {
                self.print_node(child, indent + 1, child_label);
            }
        }
    }
}

pub(crate) fn position_range_from_proto(p: &pb::PositionRange) -> mimir_promql::PositionRange {
    mimir_promql::PositionRange::new(p.start, p.end)
}
