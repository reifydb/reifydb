// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;
use crate::interface::catalog::flow::FlowId;

const FLOW: FlowId = FlowId(1);

#[test]
fn test_basic_graph_operations() {
	let mut graph = DirectedGraph::new();

	let node1 = graph.add_node(OperatorId(1), "Node 1");
	let node2 = graph.add_node(OperatorId(2), "Node 2");
	let node3 = graph.add_node(OperatorId(3), "Node 3");

	assert_eq!(graph.node_count(), 3);
	assert_eq!(graph.edge_count(), 0);

	graph.add_edge(FlowEdge::new(1, FLOW, node1, node2));
	graph.add_edge(FlowEdge::new(2, FLOW, node2, node3));

	assert_eq!(graph.edge_count(), 2);
	assert_eq!(graph.neighbors(&node1), vec![OperatorId(2)]);
	assert_eq!(graph.neighbors(&node2), vec![OperatorId(3)]);
	assert_eq!(graph.predecessors(&node3), vec![OperatorId(2)]);
}

#[test]
#[should_panic(expected = "Adding edge would create a cycle")]
fn test_cycle_detection() {
	let mut graph = DirectedGraph::new();

	let node1 = graph.add_node(OperatorId(1), "Node 1");
	let node2 = graph.add_node(OperatorId(2), "Node 2");
	let node3 = graph.add_node(OperatorId(3), "Node 3");

	graph.add_edge(FlowEdge::new(1, FLOW, node1, node2));
	graph.add_edge(FlowEdge::new(2, FLOW, node2, node3));

	graph.add_edge(FlowEdge::new(3, FLOW, node3, node1));
}

#[test]
fn test_topological_sort() {
	let mut graph = DirectedGraph::new();

	let node1 = graph.add_node(OperatorId(1), "Node 1");
	let node2 = graph.add_node(OperatorId(2), "Node 2");
	let node3 = graph.add_node(OperatorId(3), "Node 3");

	graph.add_edge(FlowEdge::new(1, FLOW, node1, node2));
	graph.add_edge(FlowEdge::new(2, FLOW, node2, node3));

	let sorted = graph.topological_sort();
	assert_eq!(sorted, vec![OperatorId(1), OperatorId(2), OperatorId(3)]);
}

#[test]
fn test_dfs_traversal() {
	let mut graph = DirectedGraph::new();

	let node1 = graph.add_node(OperatorId(1), "Node 1");
	let node2 = graph.add_node(OperatorId(2), "Node 2");
	let node3 = graph.add_node(OperatorId(3), "Node 3");
	let node4 = graph.add_node(OperatorId(4), "Node 4");

	graph.add_edge(FlowEdge::new(1, FLOW, node1, node2));
	graph.add_edge(FlowEdge::new(2, FLOW, node1, node3));
	graph.add_edge(FlowEdge::new(3, FLOW, node2, node4));

	let dfs_result = graph.dfs_from(&node1);
	assert!(dfs_result.contains(&OperatorId(1)));
	assert!(dfs_result.contains(&OperatorId(2)));
	assert!(dfs_result.contains(&OperatorId(3)));
	assert!(dfs_result.contains(&OperatorId(4)));
	assert_eq!(dfs_result.len(), 4);
}
