// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_core::{
	common::CommitVersion,
	interface::{
		catalog::flow::OperatorId,
		change::{Change, Diff},
	},
};
use reifydb_flow::context::FlowContext;
use reifydb_flow_async::operator::{HostOperator, OperatorOutput, gate::GateOperator, host::TxnHostContext};
use reifydb_routine_abi::registry::Routines;
use reifydb_rql_compiler::expression::parse_expression;
use reifydb_runtime::context::{
	RuntimeContext,
	clock::{Clock, MockClock},
	spawner::Spawner,
};
use reifydb_testing_flow::rows::{layout_of, row_values, rows_of};
use reifydb_testing_sdk::in_process::transaction::TestFlowTransaction;
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		datetime::DateTime,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};

const GATE: OperatorId = OperatorId(1);

fn gate(layout: &RowLayout, condition: &str) -> GateOperator {
	GateOperator::new(
		Some(layout.clone()),
		GATE,
		parse_expression(condition).unwrap(),
		Routines::empty(),
		RuntimeContext::builder(Spawner::inline()).clock(Clock::Real).build(),
		Arc::new(FlowContext::default()),
	)
	.unwrap()
}

fn insert(rows: Vec<Row>) -> Change {
	Change::from_flow(
		OperatorId(0),
		CommitVersion(1).into(),
		vec![Diff::insert(rows)],
		DateTime::from_epoch_millis(0).unwrap(),
	)
}

fn apply(gate: &mut GateOperator, change: Change) -> Result<OperatorOutput, ValueError> {
	let mut txn = TestFlowTransaction::new(CommitVersion(1), Clock::Mock(MockClock::new(0)));
	let mut host = TxnHostContext::new(&mut txn, GATE);
	gate.apply(&mut host, change)
}

fn inserted(layout: &RowLayout, change: &OperatorOutput, column: &str) -> Vec<String> {
	change.diffs
		.iter()
		.flat_map(|diff| match diff {
			Diff::Insert {
				post,
				..
			} => row_values(layout, post, column).iter().map(|value| value.to_string()).collect::<Vec<_>>(),
			_ => panic!("a gate over inserts must emit only inserts"),
		})
		.collect()
}

#[test]
fn the_gate_drops_none_false_and_non_boolean_rows() {
	// Only true may open the gate, and between must answer per row over a nullable column.
	let layout = layout_of(&[("a", TypeSpec::optional(ValueType::Int32))]);
	let rows = rows_of(
		&layout,
		vec![
			vec![("a", Value::Int32(1))],
			vec![(
				"a",
				Value::None {
					inner: ValueType::Int32,
				},
			)],
			vec![("a", Value::Int32(5))],
		],
	);

	let out = apply(&mut gate(&layout, "a between 2 and 10"), insert(rows.clone())).unwrap();
	assert_eq!(inserted(&layout, &out, "a"), vec!["5"]);

	let out = apply(&mut gate(&layout, "a"), insert(rows)).unwrap();
	assert!(out.diffs.is_empty());
}

#[test]
fn a_type_mismatch_builds_the_gate_and_fails_every_apply_even_on_all_none() {
	// The error must come back on every apply, otherwise a later batch opens a broken gate.
	let layout = layout_of(&[("a", TypeSpec::optional(ValueType::Int32))]);
	let mut operator = gate(&layout, "a > 'x'");
	let none = || {
		vec![(
			"a",
			Value::None {
				inner: ValueType::Int32,
			},
		)]
	};
	let rows = rows_of(&layout, vec![none(), none()]);

	let first = apply(&mut operator, insert(rows.clone())).unwrap_err();
	let second = apply(&mut operator, insert(rows)).unwrap_err();

	assert_eq!(first, second);
	assert!(first.code.starts_with("OPERATOR_02"), "{}", first.code);
}
