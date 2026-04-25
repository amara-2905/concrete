use petgraph::algo::toposort;
use petgraph::graph::{DiGraph, NodeIndex};
use petgraph::Direction::{Incoming, Outgoing};
use std::collections::HashMap;
use common::action::BuildAction;

pub struct ExecutionPlan {
    pub actions: HashMap<NodeIndex, BuildAction>,
    pub indegree: HashMap<NodeIndex, usize>,
    pub dependents: HashMap<NodeIndex, Vec<NodeIndex>>,
}

pub struct BuildGraph {
    graph: DiGraph<BuildAction, ()>,
    index: HashMap<String, NodeIndex>,
}

impl BuildGraph {
    pub fn new() -> Self {
        Self {
            graph: DiGraph::new(),
            index: HashMap::new(),
        }
    }

    pub fn add_action(&mut self, action: BuildAction) -> NodeIndex {
        let key = action.action_key.clone();
        let node = self.graph.add_node(action);
        self.index.insert(key, node);
        node
    }

    pub fn add_dependency(&mut self, from: &str, to: &str) -> anyhow::Result<()> {
        let from_node = self.index.get(from)
            .ok_or_else(|| anyhow::anyhow!("action not found: {}", from))?;
        let to_node = self.index.get(to)
            .ok_or_else(|| anyhow::anyhow!("action not found: {}", to))?;
        self.graph.add_edge(*from_node, *to_node, ());
        Ok(())
    }

    pub fn add_dependency_nodes(&mut self, from: NodeIndex, to: NodeIndex) {
        self.graph.add_edge(from, to, ());
    }

    pub fn dispatch_order(&self) -> anyhow::Result<Vec<&BuildAction>> {
        let sorted = toposort(&self.graph, None)
            .map_err(|_| anyhow::anyhow!(
                "cycle detected in build graph — this is a bug"
            ))?;

        Ok(sorted.iter().map(|&n| &self.graph[n]).collect())
    }

    pub fn len(&self) -> usize {
        self.graph.node_count()
    }

    pub fn is_empty(&self) -> bool {
        self.graph.node_count() == 0
    }

    pub fn into_execution_plan(self) -> anyhow::Result<ExecutionPlan> {
        toposort(&self.graph, None)
            .map_err(|_| anyhow::anyhow!("cycle detected in build graph — this is a bug"))?;

        let mut actions = HashMap::new();
        let mut indegree = HashMap::new();
        let mut dependents = HashMap::new();

        for node in self.graph.node_indices() {
            actions.insert(node, self.graph[node].clone());
            indegree.insert(node, self.graph.neighbors_directed(node, Incoming).count());
            dependents.insert(
                node,
                self.graph.neighbors_directed(node, Outgoing).collect(),
            );
        }

        Ok(ExecutionPlan {
            actions,
            indegree,
            dependents,
        })
    }
}
