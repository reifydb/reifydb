// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use arrow_array::RecordBatch;
use reifydb_core::{
	common::CommitVersion,
	interface::{
		catalog::flow::OperatorId,
		change::{Change, Diff},
	},
};
use reifydb_flow::context::FlowContext;
use reifydb_flow_async::operator::{HostOperator, gate::GateOperator, host::TxnHostContext};
use reifydb_routine_abi::registry::Routines;
use reifydb_rql::expression::parse_expression;
use reifydb_runtime::context::{
	RuntimeContext,
	clock::{Clock, MockClock},
	spawner::Spawner,
};
use reifydb_testing_flow::rows::{batch_of, column_values, layout_of, rows_of};
use reifydb_testing_sdk::in_process::transaction::TestFlowTransaction;
use reifydb_value::{
	error::ValueError,
	value::{Value, datetime::DateTime, value_type::ValueType},
};

const GATE: OperatorId = OperatorId(1);

fn gate(condition: &str) -> GateOperator {
	GateOperator::new(
		None,
		GATE,
		parse_expression(condition).unwrap(),
		Routines::empty(),
		RuntimeContext::builder(Spawner::inline()).clock(Clock::Real).build(),
		Arc::new(FlowContext::default()),
	)
	.unwrap()
}

fn insert(batch: RecordBatch) -> Change {
	Change::from_flow(
		OperatorId(0),
		CommitVersion(1).into(),
		vec![Diff::insert(batch)],
		DateTime::from_epoch_millis(0).unwrap(),
	)
}

fn apply(gate: &mut GateOperator, change: Change) -> Result<Change, ValueError> {
	let mut txn = TestFlowTransaction::new(CommitVersion(1), Clock::Mock(MockClock::new(0)));
	let mut host = TxnHostContext::new(&mut txn, GATE);
	gate.apply(&mut host, change)
}

fn inserted(change: &Change, column: &str) -> Vec<String> {
	change.diffs
		.iter()
		.flat_map(|diff| match diff {
			Diff::Insert {
				post,
				..
			} => column_values(post, column).iter().map(|value| value.to_string()).collect::<Vec<_>>(),
			_ => panic!("a gate over inserts must emit only inserts"),
		})
		.collect()
}

#[test]
fn the_gate_drops_none_false_and_non_boolean_rows() {
	// Only true may open the gate, and between must answer per row over a nullable column.
	let layout = layout_of(&[("a", ValueType::Option(Box::new(ValueType::Int32)))]);
	let rows = batch_of(
		&layout,
		&rows_of(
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
		),
	);

	let out = apply(&mut gate("a between 2 and 10"), insert(rows.clone())).unwrap();
	assert_eq!(inserted(&out, "a"), vec!["5"]);

	let out = apply(&mut gate("a"), insert(rows)).unwrap();
	assert!(out.diffs.is_empty());
}

#[test]
fn a_type_mismatch_builds_the_gate_and_fails_every_apply_even_on_all_none() {
	// The error must come back on every apply, otherwise a later batch opens a broken gate.
	let mut operator = gate("a > 'x'");
	let layout = layout_of(&[("a", ValueType::Option(Box::new(ValueType::Int32)))]);
	let none = || {
		vec![(
			"a",
			Value::None {
				inner: ValueType::Int32,
			},
		)]
	};
	let rows = batch_of(&layout, &rows_of(&layout, vec![none(), none()]));

	let first = apply(&mut operator, insert(rows.clone())).unwrap_err();
	let second = apply(&mut operator, insert(rows)).unwrap_err();

	assert_eq!(first, second);
	assert!(first.code.starts_with("OPERATOR_02"), "{}", first.code);
}
