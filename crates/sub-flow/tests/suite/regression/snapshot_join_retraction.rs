// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

//! The snapshot ledger exists so that a left row is retracted against the right value it was
//! actually emitted with, not the one the right side happens to hold later. Nothing downstream can
//! observe that: a materialised view sink recomputes its own delta from the row it already holds,
//! the aggregation operator reconciles against stored contributions, and the chaos oracle compares
//! a MaterializedView. All three reconcile a wrong `pre` away. So the property is only visible in
//! the diffs the operator itself returns, and that is what these tests read.

use std::sync::Arc;

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_core::{
	common::{ChangeVersion, CommitVersion, JoinType},
	interface::{
		catalog::flow::OperatorId,
		change::{Change, ChangeOrigin, Diff},
	},
	operator_with::Emit,
	row::JoinPick,
	value::rows::typed_column,
};
use reifydb_flow::context::FlowContext;
use reifydb_flow_async::operator::{
	HostOperator, OperatorOutput, TargetedDiffs,
	host::TxnHostContext,
	join::operator::{JoinOperator, JoinSideConfig},
};
use reifydb_rql_compiler::expression::parse_expression;
use reifydb_test_harness::{engine::TestEngine, operator::transaction::FlowTxn};
use reifydb_testing_flow::rows::{layout_of, row_values, rows_of};
use reifydb_value::{
	fragment::Fragment,
	value::{
		Value,
		datetime::DateTime,
		system_columns::SystemColumn,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};

const LEFT_OPERATOR: OperatorId = OperatorId(1);
const RIGHT_OPERATOR: OperatorId = OperatorId(2);
const JOIN_OPERATOR: OperatorId = OperatorId(3);

const LEFT_COLUMNS: [(&str, TypeSpec); 3] = [
	("lid", TypeSpec::bare(ValueType::Int64)),
	("k", TypeSpec::bare(ValueType::Int32)),
	("lv", TypeSpec::bare(ValueType::Int64)),
];
const RIGHT_COLUMNS: [(&str, TypeSpec); 3] = [
	("rid", TypeSpec::bare(ValueType::Int64)),
	("k", TypeSpec::bare(ValueType::Int32)),
	("rv", TypeSpec::bare(ValueType::Int64)),
];

fn side_layout(spec: &[(&str, TypeSpec)]) -> RowLayout {
	let mut columns: Vec<(&str, TypeSpec)> = spec.to_vec();
	columns.extend([
		(SystemColumn::RowNumbers.name(), TypeSpec::bare(ValueType::Uint64)),
		(SystemColumn::CreatedAt.name(), TypeSpec::bare(ValueType::DateTime)),
		(SystemColumn::UpdatedAt.name(), TypeSpec::bare(ValueType::DateTime)),
		(SystemColumn::Time.name(), TypeSpec::bare(ValueType::DateTime)),
	]);
	layout_of(&columns)
}

fn schema(spec: &[(&str, TypeSpec)]) -> RowLayout {
	RowLayout::overlay(spec.iter().map(|(name, ty)| {
		let (field_type, _) = typed_column(
			Some(ty.clone()),
			Vec::new(),
			&|| Fragment::internal("none"),
			|row, expected, found| {
				panic!("{name} row {row} holds a {found} value, the column is {expected}")
			},
		)
		.unwrap();
		(name.to_string(), field_type)
	}))
	.unwrap()
}

fn row(spec: &[(&str, TypeSpec); 3], number: u64, key: i32, value: i64) -> Vec<Row> {
	let at = DateTime::from_millis(1_000_000 + i64::try_from(number).expect("row number fits in i64 millis"));
	let cells = vec![
		(spec[0].0, Value::Int64(number as i64)),
		(spec[1].0, Value::Int32(key)),
		(spec[2].0, Value::Int64(value)),
		(SystemColumn::RowNumbers.name(), Value::Uint64(number)),
		(SystemColumn::CreatedAt.name(), Value::DateTime(at)),
		(SystemColumn::UpdatedAt.name(), Value::DateTime(at)),
		(SystemColumn::Time.name(), Value::DateTime(at)),
	];
	let layout = side_layout(spec);
	rows_of(&layout, vec![cells])
}

fn tagged(mut diff: Diff, origin: OperatorId) -> Diff {
	// The join reads the side off each diff rather than off the change, so the origin is what
	// decides whether these columns are treated as the left or the right input.
	diff.set_origin(Some(ChangeOrigin::Flow(origin)));
	diff
}

fn change(diffs: Vec<Diff>) -> Change {
	Change::from_flow(LEFT_OPERATOR, ChangeVersion::from(CommitVersion(1)), diffs, DateTime::default())
}

fn join(engine: &TestEngine) -> JoinOperator {
	JoinOperator::new(
		JoinSideConfig {
			operator: LEFT_OPERATOR,
			exprs: parse_expression("k").expect("left key parses"),
			layout: schema(&LEFT_COLUMNS),
		},
		JoinSideConfig {
			operator: RIGHT_OPERATOR,
			exprs: parse_expression("k").expect("right key parses"),
			layout: schema(&RIGHT_COLUMNS),
		},
		JOIN_OPERATOR,
		JoinType::Inner,
		None,
		engine.executor().routines.clone(),
		engine.executor().runtime_context.clone(),
		Emit::Off,
		false,
		Some(JoinPick::latest()),
		None,
		None,
		Arc::new(FlowContext::default()),
	)
	.expect("the join operator must build")
	.with_input_layouts(Some(side_layout(&LEFT_COLUMNS)), Some(side_layout(&RIGHT_COLUMNS)))
}

/// The right-side value carried by a single-row batch, looked up by name so a change in column
/// order cannot make the assertion read a different column and still pass.
fn right_value(layout: &RowLayout, rows: &[Row]) -> i64 {
	let names: Vec<String> = layout
		.columns()
		.iter()
		.filter(|column| !column.name.starts_with('#'))
		.map(|column| column.name.clone())
		.collect();
	let idx = names
		.iter()
		.position(|name| name.ends_with("rv"))
		.unwrap_or_else(|| panic!("the joined row must carry the right side's rv column; got {names:?}"));
	match row_values(layout, rows, &names[idx])[0].clone() {
		Value::Int64(v) => v,
		other => panic!("rv must be an int64, got {other:?}"),
	}
}

fn all_diffs(output: &OperatorOutput) -> &[Diff] {
	// A join has one output stream, so a per-member output here must fail the test.
	match &output.diffs {
		TargetedDiffs::All(diffs) => diffs.as_slice(),
		TargetedDiffs::PerMember(members) => panic!("a join emitted to {} members", members.len()),
	}
}

#[test]
fn a_left_update_retracts_against_the_right_value_it_was_emitted_with() {
	// The whole point of the ledger. The right side moves 10 -> 20 between the left row's insert
	// and its update, so the update's `pre` must still say 10: that is what the previous emission
	// carried, and a consumer that trusts `pre` (chaindex block_trade builds its retraction from
	// pre_data verbatim) subtracts exactly this. A `pre` of 20 subtracts something never added.
	let engine = TestEngine::new();
	let mut operator = join(&engine);
	let layout = operator
		.output_layout()
		.expect("the join builds its output layout")
		.expect("the join declares an output layout");
	let mut txn = engine.flow_txn().deferred();

	operator.apply(
		&mut TxnHostContext::new(&mut txn, JOIN_OPERATOR),
		change(vec![tagged(Diff::insert(row(&RIGHT_COLUMNS, 100, 1, 10)), RIGHT_OPERATOR)]),
	)
	.expect("the right slot is seeded");

	let inserted = operator
		.apply(
			&mut TxnHostContext::new(&mut txn, JOIN_OPERATOR),
			change(vec![tagged(Diff::insert(row(&LEFT_COLUMNS, 1, 1, 7)), LEFT_OPERATOR)]),
		)
		.expect("the left row joins");
	let [
		Diff::Insert {
			post,
			..
		},
	] = all_diffs(&inserted)
	else {
		panic!("a matched left insert must emit exactly one insert, got {:?}", inserted.diffs);
	};
	assert_eq!(right_value(&layout, post), 10, "the left row must be emitted against the slot it found");

	operator.apply(
		&mut TxnHostContext::new(&mut txn, JOIN_OPERATOR),
		change(vec![tagged(
			Diff::update(row(&RIGHT_COLUMNS, 100, 1, 10), row(&RIGHT_COLUMNS, 100, 1, 20)),
			RIGHT_OPERATOR,
		)]),
	)
	.expect("the right slot moves");

	let updated = operator
		.apply(
			&mut TxnHostContext::new(&mut txn, JOIN_OPERATOR),
			change(vec![tagged(
				Diff::update(row(&LEFT_COLUMNS, 1, 1, 7), row(&LEFT_COLUMNS, 1, 1, 8)),
				LEFT_OPERATOR,
			)]),
		)
		.expect("the left row updates");

	let [
		Diff::Update {
			pre,
			post,
			..
		},
	] = all_diffs(&updated)
	else {
		panic!("a left update under an unchanged key must emit one update, got {:?}", updated.diffs);
	};
	assert_eq!(
		right_value(&layout, pre),
		10,
		"the retraction must carry the right value the previous emission used; reading the live slot \
		 here would retract a row that was never emitted"
	);
	assert_eq!(right_value(&layout, post), 20, "and the new emission must carry the slot as it now stands");
}

#[test]
fn a_right_side_change_alone_emits_nothing() {
	// A latest+snapshot join stores the new right value for the next left arrival and publishes
	// nothing of its own. Re-emitting here would retract and re-issue every left row still inside
	// the ttl every time a dimension row ticked.
	let engine = TestEngine::new();
	let mut operator = join(&engine);
	let mut txn = engine.flow_txn().deferred();

	operator.apply(
		&mut TxnHostContext::new(&mut txn, JOIN_OPERATOR),
		change(vec![tagged(Diff::insert(row(&RIGHT_COLUMNS, 100, 1, 10)), RIGHT_OPERATOR)]),
	)
	.expect("the right slot is seeded");
	operator.apply(
		&mut TxnHostContext::new(&mut txn, JOIN_OPERATOR),
		change(vec![tagged(Diff::insert(row(&LEFT_COLUMNS, 1, 1, 7)), LEFT_OPERATOR)]),
	)
	.expect("the left row joins");

	let moved = operator
		.apply(
			&mut TxnHostContext::new(&mut txn, JOIN_OPERATOR),
			change(vec![tagged(
				Diff::update(row(&RIGHT_COLUMNS, 100, 1, 10), row(&RIGHT_COLUMNS, 100, 1, 20)),
				RIGHT_OPERATOR,
			)]),
		)
		.expect("the right slot moves");

	assert!(moved.diffs.is_empty(), "the right side must publish nothing, got {:?}", moved.diffs);
}

#[test]
fn a_left_update_against_an_unchanged_slot_still_reports_both_sides() {
	// The shortcut path: when the slot has not moved the operator skips the ledger round trip. It
	// must still emit the same pair, with the right value on both halves.
	let engine = TestEngine::new();
	let mut operator = join(&engine);
	let layout = operator
		.output_layout()
		.expect("the join builds its output layout")
		.expect("the join declares an output layout");
	let mut txn = engine.flow_txn().deferred();

	operator.apply(
		&mut TxnHostContext::new(&mut txn, JOIN_OPERATOR),
		change(vec![tagged(Diff::insert(row(&RIGHT_COLUMNS, 100, 1, 10)), RIGHT_OPERATOR)]),
	)
	.expect("the right slot is seeded");
	operator.apply(
		&mut TxnHostContext::new(&mut txn, JOIN_OPERATOR),
		change(vec![tagged(Diff::insert(row(&LEFT_COLUMNS, 1, 1, 7)), LEFT_OPERATOR)]),
	)
	.expect("the left row joins");

	let updated = operator
		.apply(
			&mut TxnHostContext::new(&mut txn, JOIN_OPERATOR),
			change(vec![tagged(
				Diff::update(row(&LEFT_COLUMNS, 1, 1, 7), row(&LEFT_COLUMNS, 1, 1, 8)),
				LEFT_OPERATOR,
			)]),
		)
		.expect("the left row updates");

	let [
		Diff::Update {
			pre,
			post,
			..
		},
	] = all_diffs(&updated)
	else {
		panic!("a left update must emit one update, got {:?}", updated.diffs);
	};
	assert_eq!(right_value(&layout, pre), 10);
	assert_eq!(right_value(&layout, post), 10, "an unmoved slot must appear on both halves");
}
