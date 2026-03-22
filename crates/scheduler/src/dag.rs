use petgraph::algo::toposort;
use petgraph::graph::{DiGraph, NodeIndex};
use std::collections::HashMap;
use common::action::BuildAction;

pub struct BuildGraph {
    graph: DiGraph<BuildAction, ()>,
    // Maps action_key -> node index for fast lookup
    index: HashMap<String, NodeIndex>,
}

impl BuildGraph {
    pub fn new() -> Self {
        Self {
            graph: DiGraph::new(),
            index: HashMap::new(),
        }
    }

    /// Add an action to the graph
    pub fn add_action(&mut self, action: BuildAction) -> NodeIndex {
        let key = action.action_key.clone();
        let node = self.graph.add_node(action);
        self.index.insert(key, node);
        node
    }

    /// Add a dependency edge — `from` must complete before `to` can start
    pub fn add_dependency(&mut self, from: &str, to: &str) -> anyhow::Result<()> {
        let from_node = self.index.get(from)
            .ok_or_else(|| anyhow::anyhow!("action not found: {}", from))?;
        let to_node = self.index.get(to)
            .ok_or_else(|| anyhow::anyhow!("action not found: {}", to))?;
        self.graph.add_edge(*from_node, *to_node, ());
        Ok(())
    }

    /// Returns actions in topological order — safe to execute in this sequence.
    /// Actions with no dependencies come first.
    /// Returns an error if the graph has a cycle (which should never happen
    /// in a valid build graph).
    pub fn dispatch_order(&self) -> anyhow::Result<Vec<&BuildAction>> {
        let sorted = toposort(&self.graph, None)
            .map_err(|_| anyhow::anyhow!(
                "cycle detected in build graph — this is a bug"
            ))?;

        Ok(sorted.iter().map(|&n| &self.graph[n]).collect())
    }

    /// How many actions are in the graph
    pub fn len(&self) -> usize {
        self.graph.node_count()
    }

    pub fn is_empty(&self) -> bool {
        self.graph.node_count() == 0
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::action::BuildAction;

    fn make_action(id: &str, key: &str) -> BuildAction {
        BuildAction {
            id: id.to_string(),
            action_key: key.to_string(),
            command: vec!["clang++".to_string()],
            inputs: vec![],
            env: vec![],
        }
    }

    #[test]
    fn test_empty_graph() {
        let graph = BuildGraph::new();
        assert!(graph.is_empty());
        let order = graph.dispatch_order().unwrap();
        assert!(order.is_empty());
    }

    #[test]
    fn test_single_action() {
        let mut graph = BuildGraph::new();
        graph.add_action(make_action("1", "key1"));
        assert_eq!(graph.len(), 1);
        let order = graph.dispatch_order().unwrap();
        assert_eq!(order.len(), 1);
        assert_eq!(order[0].id, "1");
    }

    #[test]
    fn test_topological_order() {
        let mut graph = BuildGraph::new();

        // foo.cpp depends on bar.h which must be compiled first
        graph.add_action(make_action("compile-bar", "key-bar"));
        graph.add_action(make_action("compile-foo", "key-foo"));
        graph.add_action(make_action("link", "key-link"));

        // compile-bar must happen before compile-foo
        graph.add_dependency("key-bar", "key-foo").unwrap();
        // compile-foo must happen before link
        graph.add_dependency("key-foo", "key-link").unwrap();

        let order = graph.dispatch_order().unwrap();
        assert_eq!(order.len(), 3);

        // Find positions
        let pos_bar  = order.iter().position(|a| a.id == "compile-bar").unwrap();
        let pos_foo  = order.iter().position(|a| a.id == "compile-foo").unwrap();
        let pos_link = order.iter().position(|a| a.id == "link").unwrap();

        // bar must come before foo, foo before link
        assert!(pos_bar < pos_foo);
        assert!(pos_foo < pos_link);
    }

    #[test]
    fn test_independent_actions_both_present() {
        let mut graph = BuildGraph::new();

        // Two independent files — no dependency between them
        graph.add_action(make_action("compile-a", "key-a"));
        graph.add_action(make_action("compile-b", "key-b"));

        let order = graph.dispatch_order().unwrap();
        assert_eq!(order.len(), 2);

        // Both must be present — order between them doesn't matter
        let ids: Vec<&str> = order.iter().map(|a| a.id.as_str()).collect();
        assert!(ids.contains(&"compile-a"));
        assert!(ids.contains(&"compile-b"));
    }

    #[test]
    fn test_dependency_not_found_returns_error() {
        let mut graph = BuildGraph::new();
        graph.add_action(make_action("compile-a", "key-a"));

        // key-b doesn't exist in the graph
        let result = graph.add_dependency("key-a", "key-b");
        assert!(result.is_err());
    }
}