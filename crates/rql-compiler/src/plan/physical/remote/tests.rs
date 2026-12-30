// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_rql_plan::{
	nodes::{EnvironmentNode, RemoteScanNode},
	physical::PhysicalPlan,
};
use reifydb_rql_syntax::{
	ast::ast::{
		Ast, AstStatement,
		query::{AstTake, AstTakeValue},
	},
	print::error::PrintError,
};
use reifydb_value::fragment::Fragment;

use crate::plan::physical::remote::{PushDown, try_remote_join, try_remote_push_down};

fn take(count: usize) -> Ast {
	Ast::Take(AstTake {
		token: Fragment::internal("take"),
		take: AstTakeValue::Literal(count),
	})
}

fn remote(variables: &[&str]) -> RemoteScanNode {
	remote_at("localhost:50051", 1, variables)
}

fn remote_at(address: &str, first: usize, variables: &[&str]) -> RemoteScanNode {
	RemoteScanNode {
		address: address.to_string(),
		token: None,
		query: Arc::new(AstStatement {
			nodes: vec![take(first)],
			has_pipes: false,
			is_output: false,
			rql: Fragment::None,
		}),
		local_namespace: "far".to_string(),
		remote_name: "t".to_string(),
		variables: variables.iter().map(|v| v.to_string()).collect(),
		lifted: Arc::from([]),
	}
}

fn local_remote(outcome: PushDown) -> RemoteScanNode {
	match outcome {
		PushDown::Local(PhysicalPlan::RemoteScan(node)) => node,
		PushDown::Local(other) => panic!("the remote input must come back as it was, got {other:?}"),
		PushDown::Pushed(plan) => panic!("the step must stay local, got {plan:?}"),
	}
}

#[test]
fn a_step_that_fails_to_build_stays_local() {
	// A build failure must plan the step locally on the untouched remote, never fail the query.
	let before = remote(&[]);
	let outcome = try_remote_push_down(
		PhysicalPlan::RemoteScan(before.clone()),
		|| {
			Err(PrintError::Unsupported {
				construct: "test",
			})
		},
		vec!["n".to_string()],
	)
	.unwrap();
	assert_eq!(local_remote(outcome), before);
}

#[test]
fn a_step_that_builds_but_does_not_print_stays_local() {
	// Without the print check the reader would fail at run time on a step the remote never sees.
	let before = remote(&[]);
	let outcome =
		try_remote_push_down(PhysicalPlan::RemoteScan(before.clone()), || Ok(Ast::Nop), Vec::new()).unwrap();
	assert_eq!(local_remote(outcome), before);
}

#[test]
fn a_local_input_never_builds_the_step() {
	// A step under a local input has nothing to join, so building it would be wasted or wrong.
	let outcome = try_remote_push_down(
		PhysicalPlan::Environment(EnvironmentNode {}),
		|| panic!("the step must not be built for a local input"),
		Vec::new(),
	)
	.unwrap();
	assert!(matches!(outcome, PushDown::Local(PhysicalPlan::Environment(_))), "a local input must come back local");
}

#[test]
fn a_printable_step_is_appended_and_its_variables_merged_once() {
	// A variable sent twice or lost would give the remote a wrong or missing value.
	let outcome = try_remote_push_down(
		PhysicalPlan::RemoteScan(remote(&["a"])),
		|| Ok(take(3)),
		vec!["a".to_string(), "n".to_string(), "n".to_string()],
	)
	.unwrap();
	let PushDown::Pushed(PhysicalPlan::RemoteScan(node)) = outcome else {
		panic!("a printable step on a remote input must be pushed");
	};
	assert_eq!(node.query.nodes, vec![take(1), take(3)]);
	assert_eq!(node.variables, vec!["a".to_string(), "n".to_string()]);
}

fn local_pair(outcome: PushDown<(PhysicalPlan, PhysicalPlan)>) -> (RemoteScanNode, RemoteScanNode) {
	match outcome {
		PushDown::Local((PhysicalPlan::RemoteScan(left), PhysicalPlan::RemoteScan(right))) => (left, right),
		PushDown::Local(_) => panic!("both remote inputs must come back as remote scans"),
		PushDown::Pushed(_) => panic!("the join must stay local"),
	}
}

#[test]
fn a_join_that_fails_to_build_hands_both_sides_back() {
	// A lost right side would leave the local join with nothing to join against.
	let outcome = try_remote_join(
		PhysicalPlan::RemoteScan(remote(&["a"])),
		PhysicalPlan::RemoteScan(remote_at("localhost:50051", 2, &["r"])),
		|query| {
			Err((
				PrintError::Unsupported {
					construct: "test",
				},
				query,
			))
		},
	)
	.unwrap();
	assert_eq!(local_pair(outcome), (remote(&["a"]), remote_at("localhost:50051", 2, &["r"])));
}

#[test]
fn a_join_across_two_addresses_never_builds() {
	// Two peers cannot run one query, so the join must stay local before any build.
	let left = remote(&[]);
	let right = remote_at("localhost:50052", 2, &[]);
	let outcome = try_remote_join(
		PhysicalPlan::RemoteScan(left.clone()),
		PhysicalPlan::RemoteScan(right.clone()),
		|_| panic!("a join across addresses must not be built"),
	)
	.unwrap();
	assert_eq!(local_pair(outcome), (left, right));
}

#[test]
fn a_join_that_builds_gets_the_right_query_and_merges_its_variables() {
	// The builder must see the right side's own pushed steps, and the right variables must reach the remote.
	let left = remote(&["a"]);
	let right = remote_at("localhost:50051", 2, &["a", "r"]);
	let outcome = try_remote_join(PhysicalPlan::RemoteScan(left), PhysicalPlan::RemoteScan(right), |query| {
		assert_eq!(query.nodes, vec![take(2)]);
		Ok(take(9))
	})
	.unwrap();
	let PushDown::Pushed(PhysicalPlan::RemoteScan(node)) = outcome else {
		panic!("a join that builds on one peer must be pushed");
	};
	assert_eq!(node.query.nodes, vec![take(1), take(9)]);
	assert_eq!(node.variables, vec!["a".to_string(), "r".to_string()]);
}
