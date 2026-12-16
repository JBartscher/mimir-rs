//! Ported from github.com/grafana/mimir/pkg/streamingpromql/planning/plan.go: the query plan as
//! the graph of shared nodes Go's optimization passes operate on through planning.Node pointers.
//!
//! Plans are trees of owned nodes whose shared nodes (Duplicate, MultiAggregationGroup,
//! RemoteExecutionGroup) are clones carrying the same graph identity. Passes that rely on Go's
//! pointer identity convert the plan to a PlanGraph, mutate each node once, and convert it back.

use std::collections::HashMap;

use super::node::Node;

pub type NodeRef = usize;

#[derive(Default)]
pub struct PlanGraph {
    nodes: Vec<Box<dyn Node>>,
    children: Vec<Vec<NodeRef>>,
}

impl PlanGraph {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn from_tree(root: &dyn Node) -> (Self, NodeRef) {
        let mut graph = Self::new();
        let mut shared = HashMap::new();
        let root = graph.insert_tree(root, &mut shared);
        (graph, root)
    }

    fn insert_tree(&mut self, node: &dyn Node, shared: &mut HashMap<usize, NodeRef>) -> NodeRef {
        let graph_id = node.graph_id();
        if graph_id != 0 {
            if let Some(existing) = shared.get(&graph_id) {
                return *existing;
            }
        }
        let idx = self.nodes.len();
        self.nodes.push(node.clone_box());
        self.children.push(Vec::new());
        if graph_id != 0 {
            shared.insert(graph_id, idx);
        }
        let children = (0..node.child_count())
            .filter_map(|i| node.child(i))
            .map(|child| self.insert_tree(child, shared))
            .collect();
        self.children[idx] = children;
        idx
    }

    /// Adds a node whose children are `children`. The node's own children, if any, are only used
    /// for the methods that look at them (such as result_type) until the plan is converted back.
    pub fn add(&mut self, node: Box<dyn Node>, children: Vec<NodeRef>) -> NodeRef {
        self.nodes.push(node);
        self.children.push(children);
        self.nodes.len() - 1
    }

    pub fn node(&self, node: NodeRef) -> &dyn Node {
        self.nodes[node].as_ref()
    }

    pub fn node_mut(&mut self, node: NodeRef) -> &mut Box<dyn Node> {
        &mut self.nodes[node]
    }

    pub fn set_node(&mut self, node: NodeRef, value: Box<dyn Node>) {
        self.nodes[node] = value;
    }

    pub fn children(&self, node: NodeRef) -> &[NodeRef] {
        &self.children[node]
    }

    pub fn child_count(&self, node: NodeRef) -> usize {
        self.children[node].len()
    }

    pub fn child(&self, node: NodeRef, idx: usize) -> NodeRef {
        self.children[node][idx]
    }

    /// Go `Node.ReplaceChild`.
    pub fn replace_child(
        &mut self,
        node: NodeRef,
        idx: usize,
        child: NodeRef,
    ) -> Result<(), String> {
        let count = self.children[node].len();
        if idx >= count {
            return Err(format!(
                "node of type {} has {count} children, but attempted to replace child at index {idx}",
                self.nodes[node].type_name()
            ));
        }
        self.children[node][idx] = child;
        Ok(())
    }

    pub fn push_child(&mut self, node: NodeRef, child: NodeRef) {
        self.children[node].push(child);
    }

    /// The subtree rooted at `node` as an owned tree, shared nodes cloned per parent.
    pub fn subtree(&self, node: NodeRef) -> Result<Box<dyn Node>, String> {
        let mut built = HashMap::new();
        self.build(node, &mut built)
    }

    fn build(
        &self,
        node: NodeRef,
        built: &mut HashMap<NodeRef, Option<Box<dyn Node>>>,
    ) -> Result<Box<dyn Node>, String> {
        match built.get(&node) {
            Some(Some(existing)) => return Ok(existing.clone_box()),
            Some(None) => {
                return Err(format!(
                    "node of type {} is shared by several parents but has no graph identity",
                    self.nodes[node].type_name()
                ))
            }
            None => {}
        }
        let mut children = Vec::with_capacity(self.children[node].len());
        for child in &self.children[node] {
            children.push(self.build(*child, built)?);
        }
        let mut result = self.nodes[node].clone_box();
        if !children.is_empty() || result.child_count() > 0 {
            result.set_children(children)?;
        }
        let shared = (result.graph_id() != 0).then(|| result.clone_box());
        built.insert(node, shared);
        Ok(result)
    }
}
