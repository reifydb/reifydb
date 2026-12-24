// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb::{
	model::{
		common::{WindowKind, WindowSize},
		flow::operator::OperatorDef,
		interface::catalog::flow::OperatorId,
		operator_with::Windows,
	},
	value::value::duration::Duration,
};
use reifydb_testing::prelude::*;

use crate::flow::state::window_group::{
	Kind, MEMBERS, SIZES, create_group, create_input, group_dag, memory, sink_view_below, view_id, window_nodes,
};

fn windows_of(ty: &OperatorDef) -> &Windows {
	match ty {
		OperatorDef::Apply {
			with,
			..
		} => &with.windows,
		OperatorDef::Window {
			with,
			..
		} => &with.windows,
		other => panic!("{other:?} is no window node"),
	}
}

fn tumbling(seconds: u64) -> WindowKind {
	WindowKind::Tumbling {
		size: WindowSize::Duration(Duration::from_seconds_const(seconds as i64)),
	}
}

#[test]
fn a_tumbling_group_of_three_is_one_window_node_with_a_child_per_member_in_member_order() {
	// A group compiled per member runs coord and extract three times; reversed members feed 4s rows to the 1s view.
	for kind in Kind::ALL {
		let db = memory();
		create_input(&db);
		create_group(&db, kind, &SIZES, "");
		let dag = group_dag(&db);

		let nodes = window_nodes(&dag);
		assert_eq!(nodes.len(), 1, "{kind:?}: one window node for the whole group");
		let window = nodes[0];
		assert_eq!(dag.get_operator_ids().count(), 5, "{kind:?}: source, window node and three sinks");
		let source = dag.get_operator_ids().min().expect("the flow has a source");

		let members = windows_of(&window.ty).members();
		assert_eq!(members.len(), 3, "{kind:?}: three members");
		for (i, member) in members.iter().enumerate() {
			assert_eq!(
				member.state,
				OperatorId(source.0 + 1 + i as u64),
				"{kind:?}: state id of member {i}"
			);
			assert!(dag.get_operator(&member.state).is_none(), "{kind:?}: a state id is no node");
		}
		assert_eq!(members[0].window, tumbling(1), "{kind:?}");
		assert_eq!(members[1].window, tumbling(2), "{kind:?}");
		assert_eq!(members[2].window, tumbling(4), "{kind:?}");
		assert_eq!(window.id, OperatorId(source.0 + 4), "{kind:?}: the window node comes after the state ids");

		assert_eq!(window.outputs.len(), 3, "{kind:?}: one child per member");
		for (i, child) in window.outputs.iter().enumerate() {
			assert_eq!(*child, OperatorId(window.id.0 + 1 + i as u64), "{kind:?}: sink {i} id");
			assert_eq!(sink_view_below(&dag, *child), view_id(&db, MEMBERS[i]), "{kind:?}: child {i}");
		}
	}
}

#[test]
fn a_tail_after_the_window_hangs_under_the_child_of_its_own_member() {
	// Every tail attached to child 0 leaves two members without a child, so their views stay empty.
	let db = memory();
	create_input(&db);
	create_group(&db, Kind::BuiltIn, &SIZES, "| map { g: g, total: total * 2 }");
	let dag = group_dag(&db);

	let nodes = window_nodes(&dag);
	assert_eq!(nodes.len(), 1, "one window node for the whole group");
	let window = nodes[0];
	assert_eq!(dag.get_operator_ids().count(), 8, "source, window node, three tails and three sinks");
	assert_eq!(window.outputs.len(), 3, "one child per member");
	for (i, child) in window.outputs.iter().enumerate() {
		let tail = dag.get_operator(child).expect("the child is a node");
		assert!(
			matches!(tail.ty, OperatorDef::Map { .. }),
			"child {i} is the tail of member {i}: {:?}",
			tail.ty
		);
		assert_eq!(tail.id, OperatorId(window.id.0 + 1 + 2 * i as u64), "tail {i} id");
		assert_eq!(tail.outputs, vec![OperatorId(tail.id.0 + 1)], "tail {i} feeds its own sink only");
		assert_eq!(sink_view_below(&dag, *child), view_id(&db, MEMBERS[i]), "tail {i} leads to view {i}");
	}
}

#[test]
fn a_group_of_one_member_keeps_a_plain_single_window_node() {
	// A group of one merged into a member list moves its state off the node id and adds a write per rollover.
	for kind in Kind::ALL {
		let db = memory();
		create_input(&db);
		create_group(&db, kind, &["1s"], "");
		let dag = group_dag(&db);

		let nodes = window_nodes(&dag);
		assert_eq!(nodes.len(), 1, "{kind:?}");
		assert_eq!(dag.get_operator_ids().count(), 3, "{kind:?}: source, window node, sink");
		let source = dag.get_operator_ids().min().expect("the flow has a source");
		assert_eq!(nodes[0].id, OperatorId(source.0 + 1), "{kind:?}: no state id is taken");
		assert_eq!(windows_of(&nodes[0].ty), &Windows::Single(tumbling(1), None), "{kind:?}");
		assert_eq!(nodes[0].outputs, vec![OperatorId(source.0 + 2)], "{kind:?}");
	}
}

#[test]
fn a_rolling_group_keeps_one_window_node_per_member() {
	// A rolling member in a member list is refused by the member driver, so a merged rolling group never starts.
	let db = memory();
	create_input(&db);
	db.admin(
		"create deferred windowed view group app::grp { c: int64 } with { members: [ { view: app::g1, duration: 5s, \
		 pane: 1s }, { view: app::g2, duration: 10s, pane: 1s } ] } as { FROM app::t | window rolling { c: \
		 math::count(id) } }",
	);
	let dag = group_dag(&db);

	let nodes = window_nodes(&dag);
	assert_eq!(nodes.len(), 2, "one window node per rolling member");
	assert_eq!(dag.get_operator_ids().count(), 5, "source, two window nodes, two sinks");
	let source = dag.get_operator_ids().min().expect("the flow has a source");
	for (i, node) in nodes.iter().enumerate() {
		assert_eq!(node.id, OperatorId(source.0 + 1 + 2 * i as u64), "window node {i} id");
		assert!(
			matches!(windows_of(&node.ty), Windows::Single(WindowKind::Rolling { .. }, _)),
			"window node {i} holds one rolling window: {:?}",
			node.ty
		);
		assert_eq!(node.outputs, vec![OperatorId(node.id.0 + 1)], "window node {i} feeds its own sink");
		assert_eq!(sink_view_below(&dag, node.id), view_id(&db, MEMBERS[i]), "window node {i}");
	}
}
