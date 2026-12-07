use std::collections::BTreeMap;

use super::graph::*;
use super::model::*;

fn deploy(name: &str) -> QueryEndpoint {
    QueryEndpoint::Deployment(name.to_string())
}

fn table(name: &str) -> QueryEndpoint {
    QueryEndpoint::Table(name.to_string())
}

fn query(id: &str, sources: Vec<QueryEndpoint>, target: QueryEndpoint) -> StreamingQuery {
    StreamingQuery {
        id: id.to_string(),
        sql: String::new(),
        kind: QueryKind::StreamingInsert,
        query_start_ts: 0,
        sources,
        target,
        cursors: BTreeMap::new(),
    }
}

#[test]
fn self_loop_is_detected() {
    let graph = DependencyGraph::new();
    let found = graph.loop_with(&[deploy("x")], &deploy("x")).unwrap();
    assert_eq!(found, QueryLoop(vec![deploy("x"), deploy("x")]));
    assert_eq!(found.to_string(), "deploy.x -> deploy.x");
}

#[test]
fn two_deployment_loop_is_detected() {
    let graph = DependencyGraph::from_queries(&[query("q1", vec![deploy("x")], deploy("y"))]);
    let found = graph.loop_with(&[deploy("y")], &deploy("x")).unwrap();
    assert_eq!(found.to_string(), "deploy.y -> deploy.x -> deploy.y");
}

#[test]
fn loop_through_a_table_is_detected() {
    let mut graph = DependencyGraph::new();
    graph.add_edges(&[deploy("x")], &table("t"));
    graph.add_edges(&[table("t")], &deploy("y"));
    let found = graph.loop_with(&[deploy("y")], &deploy("x")).unwrap();
    assert_eq!(found.to_string(), "deploy.y -> deploy.x -> t -> deploy.y");
}

#[test]
fn loop_through_any_of_several_sources_is_detected() {
    let graph = DependencyGraph::from_queries(&[query("q1", vec![deploy("x")], deploy("y"))]);
    let found = graph
        .loop_with(&[deploy("z"), deploy("y")], &deploy("x"))
        .unwrap();
    assert_eq!(found.to_string(), "deploy.y -> deploy.x -> deploy.y");
}

#[test]
fn diamonds_and_chains_are_accepted() {
    // a -> b -> d and a -> c -> d.
    let graph = DependencyGraph::from_queries(&[
        query("q1", vec![deploy("a")], deploy("b")),
        query("q2", vec![deploy("a")], table("c")),
        query("q3", vec![deploy("b")], deploy("d")),
    ]);
    assert_eq!(graph.loop_with(&[table("c")], &deploy("d")), None);
    // Extending past the diamond's sink and adding a second edge into it.
    assert_eq!(graph.loop_with(&[deploy("d")], &deploy("e")), None);
    assert_eq!(graph.loop_with(&[deploy("a")], &deploy("d")), None);
    // A deployment and a table with the same name are different nodes.
    assert_eq!(graph.loop_with(&[deploy("d")], &table("a")), None);
}
