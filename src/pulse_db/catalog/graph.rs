//! The dependency graph of streaming queries (see `docs/ARCHITECTURE.md` §10.6, "Loops").

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use super::model::{QueryEndpoint, StreamingQuery};

/// A loop of endpoints that a streaming query would close. The first endpoint is repeated at
/// the end, e.g. `deploy.x -> deploy.y -> deploy.x`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueryLoop(pub Vec<QueryEndpoint>);

impl fmt::Display for QueryLoop {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (i, endpoint) in self.0.iter().enumerate() {
            if i > 0 {
                f.write_str(" -> ")?;
            }
            write!(f, "{endpoint}")?;
        }
        Ok(())
    }
}

/// A directed graph whose nodes are deployments and tables and whose edges go from each
/// streaming query's sources to its target. Query kinds only contribute edges
/// ([`DependencyGraph::add_edges`]), so new kinds (such as table followers) need no changes here.
#[derive(Debug, Clone, Default)]
pub struct DependencyGraph {
    edges: BTreeMap<QueryEndpoint, BTreeSet<QueryEndpoint>>,
}

impl DependencyGraph {
    pub fn new() -> Self {
        Self::default()
    }

    /// The graph of the given streaming queries.
    pub fn from_queries<'a>(queries: impl IntoIterator<Item = &'a StreamingQuery>) -> Self {
        let mut graph = Self::new();
        for query in queries {
            graph.add_query(query);
        }
        graph
    }

    pub fn add_query(&mut self, query: &StreamingQuery) {
        self.add_edges(&query.sources, &query.target);
    }

    /// Adds an edge from each source to `target`.
    pub fn add_edges(&mut self, sources: &[QueryEndpoint], target: &QueryEndpoint) {
        for source in sources {
            self.edges
                .entry(source.clone())
                .or_default()
                .insert(target.clone());
        }
    }

    /// The loop that adding edges from `sources` to `target` would close, if any. The loop
    /// starts and ends at the closing edge's source: `source -> target -> ... -> source`.
    pub fn loop_with(
        &self,
        sources: &[QueryEndpoint],
        target: &QueryEndpoint,
    ) -> Option<QueryLoop> {
        sources.iter().find_map(|source| {
            let mut path = self.path(target, source)?;
            path.insert(0, source.clone());
            Some(QueryLoop(path))
        })
    }

    /// A path of edges from `from` to `to` (both included); `[from]` when they are equal.
    fn path(&self, from: &QueryEndpoint, to: &QueryEndpoint) -> Option<Vec<QueryEndpoint>> {
        let mut parents: BTreeMap<&QueryEndpoint, &QueryEndpoint> = BTreeMap::new();
        let mut visited: BTreeSet<&QueryEndpoint> = BTreeSet::from([from]);
        let mut stack = vec![from];
        while let Some(node) = stack.pop() {
            if node == to {
                let mut path = vec![node.clone()];
                let mut current = node;
                while let Some(parent) = parents.get(current) {
                    path.push((*parent).clone());
                    current = parent;
                }
                path.reverse();
                return Some(path);
            }
            for next in self.edges.get(node).into_iter().flatten() {
                if visited.insert(next) {
                    parents.insert(next, node);
                    stack.push(next);
                }
            }
        }
        None
    }
}
