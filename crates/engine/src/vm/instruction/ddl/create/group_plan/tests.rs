// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	common::{OnEmpty, WindowKind, WindowSize},
	operator_with::{ApplyWith, WindowWith, Windows, WithSpan},
};
use reifydb_rql_compiler::{
	nodes::{ApplyNode, EnvironmentNode, ExtendNode, FilterNode, WindowNode},
	query::QueryPlan,
};
use reifydb_rql_expression::{Expression, constant::ConstantExpression};
use reifydb_value::{factory::time::secs, fragment::Fragment};

use super::{MemberCut, cut_member, first_differing_member, merges_into_one_node};

fn number(text: &str) -> Expression {
	Expression::Constant(ConstantExpression::Number {
		fragment: Fragment::internal(text),
	})
}

fn tumbling(seconds: u64) -> WindowKind {
	WindowKind::Tumbling {
		size: WindowSize::Duration(secs(seconds)),
	}
}

fn rolling(seconds: u64) -> WindowKind {
	WindowKind::Rolling {
		size: WindowSize::Duration(secs(seconds)),
		pane: Some(secs(1)),
		lag: None,
		on_empty: OnEmpty::default(),
	}
}

fn source() -> QueryPlan {
	QueryPlan::Environment(EnvironmentNode {})
}

fn filtered(condition: &str) -> QueryPlan {
	QueryPlan::Filter(FilterNode {
		input: Box::new(source()),
		conditions: vec![number(condition)],
	})
}

fn apply(kind: WindowKind, immutable: Option<u64>, param: &str, drop_span: Option<u64>) -> QueryPlan {
	QueryPlan::Apply(ApplyNode {
		input: Some(Box::new(QueryPlan::SharedInput)),
		operator: Fragment::internal("vwap"),
		params: vec![number(param)],
		with: ApplyWith {
			windows: Windows::Single(kind, immutable.map(|seconds| WithSpan::Duration(secs(seconds)))),
			drop: drop_span.map(|seconds| WithSpan::Duration(secs(seconds))),
			forget: None,
		},
	})
}

fn window(kind: WindowKind, group_by: &str) -> QueryPlan {
	QueryPlan::Window(WindowNode {
		input: Some(Box::new(QueryPlan::SharedInput)),
		group_by: vec![number(group_by)],
		aggregations: vec![number("7")],
		with: WindowWith {
			windows: Windows::Single(kind, None),
			drop: None,
		},
		fragment: Fragment::internal("window"),
	})
}

fn extended(input: QueryPlan, value: &str) -> QueryPlan {
	QueryPlan::Extend(ExtendNode {
		input: Some(Box::new(input)),
		extend: vec![number(value)],
	})
}

fn cuts(members: Vec<(QueryPlan, QueryPlan)>) -> Vec<MemberCut> {
	members.into_iter()
		.map(|(prefix, plan)| cut_member(prefix, &plan).expect("the member holds a window on its main chain"))
		.collect()
}

#[test]
fn members_that_differ_only_in_window_size_and_immutable_are_accepted_and_merge() {
	// A compare that includes the member window refuses every group, since members always differ in size.
	let cuts = cuts(vec![
		(filtered("1"), apply(tumbling(1), None, "5", Some(30))),
		(filtered("1"), apply(tumbling(60), Some(2), "5", Some(30))),
		(filtered("1"), apply(tumbling(3600), Some(9), "5", Some(30))),
	]);
	assert_eq!(first_differing_member(&cuts), None);
	assert!(merges_into_one_node(&cuts));
	assert_eq!(cuts[1].windows, Windows::Single(tumbling(60), Some(WithSpan::Duration(secs(2)))));
}

#[test]
fn a_member_with_other_params_is_refused_and_named() {
	// Without the compare member 1 silently runs with member 0's params inside the one shared node.
	let cuts = cuts(vec![
		(filtered("1"), apply(tumbling(1), None, "5", None)),
		(filtered("1"), apply(tumbling(60), None, "5", None)),
		(filtered("1"), apply(tumbling(3600), None, "6", None)),
	]);
	assert_eq!(first_differing_member(&cuts), Some(2));
}

#[test]
fn a_member_with_another_drop_is_refused() {
	// Without the compare member 1 silently seals with member 0's drop span.
	let cuts = cuts(vec![
		(filtered("1"), apply(tumbling(1), None, "5", Some(30))),
		(filtered("1"), apply(tumbling(60), None, "5", Some(31))),
	]);
	assert_eq!(first_differing_member(&cuts), Some(1));
}

#[test]
fn a_member_with_another_group_by_is_refused() {
	// Without the compare member 1 is silently grouped by member 0's key.
	let cuts = cuts(vec![
		(filtered("1"), window(tumbling(1), "pair")),
		(filtered("1"), window(tumbling(60), "venue")),
	]);
	assert_eq!(first_differing_member(&cuts), Some(1));
}

#[test]
fn a_member_with_another_prefix_is_refused() {
	// Without the prefix compare member 1's own filter is dropped and it reads member 0's input.
	let cuts =
		cuts(vec![(filtered("1"), window(tumbling(1), "pair")), (filtered("2"), window(tumbling(60), "pair"))]);
	assert_eq!(first_differing_member(&cuts), Some(1));
}

#[test]
fn tails_may_differ_per_member_and_are_cut_off_above_the_window() {
	// A compare that reaches into the tail refuses the polaris shape, whose extend differs per member.
	let cuts = cuts(vec![
		(filtered("1"), extended(window(tumbling(1), "pair"), "1")),
		(filtered("1"), extended(window(tumbling(60), "pair"), "60")),
	]);
	assert_eq!(first_differing_member(&cuts), None);
	assert!(merges_into_one_node(&cuts));
	assert_eq!(cuts[0].tail, extended(QueryPlan::SharedWindow, "1"));
	assert_eq!(cuts[1].tail, extended(QueryPlan::SharedWindow, "60"));
	assert_eq!(cuts[0].window, cuts[1].window);
}

#[test]
fn a_group_of_one_and_a_group_with_a_rolling_member_keep_one_node_per_member() {
	// Merging a rolling member hands the tumbling member driver a window kind it refuses at build.
	let one = cuts(vec![(filtered("1"), window(tumbling(1), "pair"))]);
	assert!(!merges_into_one_node(&one));
	let all_rolling =
		cuts(vec![(filtered("1"), window(rolling(5), "pair")), (filtered("1"), window(rolling(10), "pair"))]);
	assert_eq!(first_differing_member(&all_rolling), None);
	assert!(!merges_into_one_node(&all_rolling));
	let mixed =
		cuts(vec![(filtered("1"), window(tumbling(5), "pair")), (filtered("1"), window(rolling(10), "pair"))]);
	assert!(!merges_into_one_node(&mixed));
}
