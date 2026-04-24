use petgraph::algo::toposort;
use petgraph::graph::{DiGraph, NodeIndex};
use std::collections::HashMap;
use common::action::BuildAction;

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
}
