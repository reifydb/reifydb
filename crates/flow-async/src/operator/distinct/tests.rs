// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::BTreeMap, slice::from_ref, sync::Arc};

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_core::{
	common::{ChangeVersion, CommitVersion},
	interface::{
		catalog::flow::OperatorId,
		change::{Change, Diff, Diffs},
	},
	key::{
		any::TaggedKey,
		operator::state::{GroupStateKey, KeyspaceId, group::GroupId},
	},
	metrics::heap::DropCounts,
	state::timer::StateStore,
};
use reifydb_flow::context::FlowContext;
use reifydb_runtime::context::{RuntimeContext, spawner::Spawner};
use reifydb_test_harness::engine::TestEngine;
use reifydb_testing_flow::rows::{layout_of, row_values, rows_of};
use reifydb_value::value::{
	Value,
	datetime::DateTime,
	system_columns::SystemColumn,
	value_type::{ValueType, type_spec::TypeSpec},
};

use crate::{
	operator::{
		HostOperator,
		distinct::operator::{DistinctOperator, DistinctPlan},
		host::TxnHostContext,
		state::tests::scan_operator,
	},
	transaction::{
		deferred::DeferredTransaction, row_number::RowNumberExtension, state::StateExtension, tests::FlowTxn,
	},
};

fn make_op(operator_id: u64, engine: &TestEngine) -> DistinctOperator {
	let routines = engine.executor().routines.clone();
	let rc = RuntimeContext::builder(Spawner::inline()).clock(engine.clock().clone()).build();
	DistinctOperator::new(
		Some(keyed_layout()),
		OperatorId(operator_id),
		Vec::new(),
		routines,
		rc,
		Arc::new(FlowContext::default()),
	)
	.expect("the distinct operator must build")
}

fn host(txn: &mut DeferredTransaction, operator: OperatorId) -> TxnHostContext<'_, DeferredTransaction> {
	TxnHostContext::new(txn, operator)
}

fn keyed_layout() -> RowLayout {
	layout_of(&[
		("k", TypeSpec::bare(ValueType::Int64)),
		(SystemColumn::RowNumbers.name(), TypeSpec::bare(ValueType::Uint64)),
		(SystemColumn::CreatedAt.name(), TypeSpec::bare(ValueType::DateTime)),
		(SystemColumn::UpdatedAt.name(), TypeSpec::bare(ValueType::DateTime)),
		(SystemColumn::Time.name(), TypeSpec::bare(ValueType::DateTime)),
	])
}

fn keyed_row(value: i64, row_num: u64, changed_at: DateTime) -> Vec<Row> {
	let layout = keyed_layout();
	rows_of(
		&layout,
		vec![vec![
			("k", Value::Int64(value)),
			(SystemColumn::RowNumbers.name(), Value::Uint64(row_num)),
			(SystemColumn::CreatedAt.name(), Value::DateTime(changed_at)),
			(SystemColumn::UpdatedAt.name(), Value::DateTime(changed_at)),
			(SystemColumn::Time.name(), Value::DateTime(changed_at)),
		]],
	)
}

fn build_insert(value: i64, row_num: u64) -> Change {
	let changed_at = DateTime::default();
	let columns = keyed_row(value, row_num, changed_at);
	let mut diffs = Diffs::new();
	diffs.push(Diff::insert(columns));
	Change::from_flow(OperatorId(99), ChangeVersion::from(CommitVersion(1)), diffs, changed_at)
}

fn build_remove(value: i64, row_num: u64) -> Change {
	let changed_at = DateTime::default();
	let columns = keyed_row(value, row_num, changed_at);
	let mut diffs = Diffs::new();
	diffs.push(Diff::remove(columns));
	Change::from_flow(OperatorId(99), ChangeVersion::from(CommitVersion(1)), diffs, changed_at)
}

fn persisted_rows(op: &DistinctOperator, txn: &mut DeferredTransaction) -> BTreeMap<Vec<u8>, Vec<u8>> {
	let mut out = BTreeMap::new();
	for item in scan_operator(txn, op.plan.operator) {
		let TaggedKey::OperatorState(decoded) = &item.key else {
			panic!("internal state key");
		};
		if decoded.keyspace == KeyspaceId::DISTINCT_ENTRY {
			out.insert(decoded.inner().as_bytes().to_vec(), item.bytes.to_vec());
		}
	}
	if let Some(row) = layout_row(op, txn) {
		out.insert(vec![u8::MAX], row);
	}
	out
}

fn layout_row(op: &DistinctOperator, txn: &mut DeferredTransaction) -> Option<Vec<u8>> {
	host(txn, op.plan.operator)
		.state_get(from_ref(&DistinctPlan::layout_storage_key()))
		.unwrap()
		.pop()
		.flatten()
		.map(|row| row.body().to_vec())
}

fn entry_groups(op: &DistinctOperator, txn: &mut DeferredTransaction) -> Vec<GroupId> {
	let mut out = Vec::new();
	for item in scan_operator(txn, op.plan.operator) {
		let TaggedKey::OperatorState(decoded) = &item.key else {
			panic!("internal state key");
		};
		if decoded.keyspace == KeyspaceId::DISTINCT_ENTRY {
			out.push(decoded.group);
		}
	}
	out
}

fn erase_group_data(op: &DistinctOperator, txn: &mut DeferredTransaction, group: GroupId) -> usize {
	let mut erased = 0;
	for item in scan_operator(txn, op.plan.operator) {
		let TaggedKey::OperatorState(decoded) = &item.key else {
			panic!("internal state key");
		};
		if decoded.group == group && decoded.keyspace.is_data() {
			let key = GroupStateKey::from_framed(decoded.inner())
				.expect("distinct state rows carry a framed inner key");
			txn.state_remove(op.plan.operator, from_ref(&key)).unwrap();
			erased += 1;
		}
	}
	erased
}

#[test]
fn apply_persists_only_mutated_entries() {
	let engine = TestEngine::new();
	let mock_clock = engine.mock_clock();
	let mut op = make_op(4, &engine);
	let operator = op.plan.operator;
	let mut txn = engine.flow_txn().catalog(engine.catalog()).deferred();

	op.apply(&mut host(&mut txn, operator), build_insert(42, 1)).unwrap();
	op.apply(&mut host(&mut txn, operator), build_insert(43, 2)).unwrap();
	let after_first = persisted_rows(&op, &mut txn);
	assert_eq!(after_first.len(), 3, "two distinct entry rows plus the layout row");

	mock_clock.advance_millis(10);
	op.apply(&mut host(&mut txn, operator), build_remove(42, 99)).unwrap();
	assert_eq!(persisted_rows(&op, &mut txn), after_first, "a read-only touch must not rewrite any persisted row");

	mock_clock.advance_millis(10);
	op.apply(&mut host(&mut txn, operator), build_insert(44, 3)).unwrap();
	let after_third = persisted_rows(&op, &mut txn);
	assert_eq!(after_third.len(), 4, "exactly one new distinct entry row");
	for (key, row) in &after_first {
		assert_eq!(after_third.get(key), Some(row), "untouched rows must stay byte-identical");
	}
}

#[test]
fn a_value_whose_entry_was_forgotten_republishes_over_the_row_the_sink_still_holds() {
	let engine = TestEngine::new();
	let mut op = make_op(6, &engine);
	let operator = op.plan.operator;
	let mut txn = engine.flow_txn().catalog(engine.catalog()).deferred();

	let first = op.apply(&mut host(&mut txn, operator), build_insert(42, 1)).unwrap();
	let Some(Diff::Insert {
		post,
		..
	}) = first.diffs.iter().next()
	else {
		panic!("the first sighting of a value must be an insert");
	};
	let output = op.output_layout().unwrap().unwrap();
	let published = row_values(&output, post, SystemColumn::RowNumbers.name())[0].clone();
	let groups = entry_groups(&op, &mut txn);
	assert_eq!(groups.len(), 1, "precondition: exactly one distinct entry is persisted");
	let erased = erase_group_data(&op, &mut txn, groups[0]);
	assert!(erased > 0, "precondition: compaction must have erased the entry");
	assert!(
		txn.get_row_numbers_for_groups(op.plan.operator, &[groups[0]])
			.unwrap()
			.into_iter()
			.next()
			.unwrap()
			.is_some(),
		"precondition: compaction must leave the mapping behind, or there is nothing to collide with"
	);

	op = make_op(6, &engine);

	let second = op.apply(&mut host(&mut txn, operator), build_insert(42, 2)).unwrap();
	let Some(diff) = second.diffs.iter().next() else {
		panic!("a value the operator has forgotten must be republished, not swallowed");
	};
	let Diff::Update {
		post,
		..
	} = diff
	else {
		panic!("republishing over a row the sink still holds must be an update, got {diff:?}");
	};
	assert_eq!(
		row_values(&output, post, SystemColumn::RowNumbers.name())[0],
		published,
		"and it must reuse the row number the sink already knows, or the value now occupies two rows"
	);
}

#[test]
fn layout_row_rewritten_only_on_change() {
	let engine = TestEngine::new();
	let mock_clock = engine.mock_clock();
	let mut op = make_op(5, &engine);
	let operator = op.plan.operator;
	let mut txn = engine.flow_txn().catalog(engine.catalog()).deferred();

	op.apply(&mut host(&mut txn, operator), build_insert(42, 1)).unwrap();
	let first_layout = layout_row(&op, &mut txn).expect("layout row present after the first apply");

	mock_clock.advance_millis(10);
	op.apply(&mut host(&mut txn, operator), build_insert(45, 2)).unwrap();
	assert_eq!(layout_row(&op, &mut txn), Some(first_layout), "an unchanged layout must not be rewritten");
}

#[test]
fn the_distinct_sample_reports_a_remove_of_a_forgotten_entry() {
	let engine = TestEngine::new();
	let mut op = make_op(7, &engine);
	let operator = op.plan.operator;
	let mut txn = engine.flow_txn().catalog(engine.catalog()).deferred();

	let out = op.apply(&mut host(&mut txn, operator), build_remove(42, 1)).unwrap();

	assert!(out.diffs.is_empty(), "a remove with no entry must emit nothing, got {:?}", out.diffs);
	assert_eq!(
		op.sample().expect("distinct reports a sample").drops,
		DropCounts {
			removes_of_forgotten_distinct: Some(1),
			..DropCounts::default()
		}
	);
}

fn any_layout() -> RowLayout {
	layout_of(&[
		("k", TypeSpec::optional(ValueType::Any)),
		(SystemColumn::RowNumbers.name(), TypeSpec::bare(ValueType::Uint64)),
		(SystemColumn::CreatedAt.name(), TypeSpec::bare(ValueType::DateTime)),
		(SystemColumn::UpdatedAt.name(), TypeSpec::bare(ValueType::DateTime)),
		(SystemColumn::Time.name(), TypeSpec::bare(ValueType::DateTime)),
	])
}

fn any_change(values: Vec<(Value, u64)>, remove: bool) -> Change {
	let changed_at = DateTime::default();
	let rows = rows_of(
		&any_layout(),
		values.into_iter()
			.map(|(value, row_num)| {
				vec![
					("k", value),
					(SystemColumn::RowNumbers.name(), Value::Uint64(row_num)),
					(SystemColumn::CreatedAt.name(), Value::DateTime(changed_at)),
					(SystemColumn::UpdatedAt.name(), Value::DateTime(changed_at)),
					(SystemColumn::Time.name(), Value::DateTime(changed_at)),
				]
			})
			.collect(),
	);
	let mut diffs = Diffs::new();
	diffs.push(if remove {
		Diff::remove(rows)
	} else {
		Diff::insert(rows)
	});
	Change::from_flow(OperatorId(99), ChangeVersion::from(CommitVersion(1)), diffs, changed_at)
}

#[test]
fn a_none_in_an_any_key_retracts_in_a_batch_whose_other_values_differ() {
	// the none is keyed under int8 in a mixed batch and must still be found from a none only batch
	let engine = TestEngine::new();
	let routines = engine.executor().routines.clone();
	let rc = RuntimeContext::builder(Spawner::inline()).clock(engine.clock().clone()).build();
	let mut op = DistinctOperator::new(
		Some(any_layout()),
		OperatorId(8),
		Vec::new(),
		routines,
		rc,
		Arc::new(FlowContext::default()),
	)
	.expect("the distinct operator must build");
	let operator = op.plan.operator;
	let mut txn = engine.flow_txn().catalog(engine.catalog()).deferred();

	op.apply(&mut host(&mut txn, operator), any_change(vec![(Value::Int8(1), 1), (Value::none(), 2)], false))
		.unwrap();
	assert_eq!(entry_groups(&op, &mut txn).len(), 2, "precondition: the value and the none are two entries");

	let out = op.apply(&mut host(&mut txn, operator), any_change(vec![(Value::none(), 2)], true)).unwrap();

	assert!(
		matches!(out.diffs.iter().collect::<Vec<_>>().as_slice(), [Diff::Remove { .. }]),
		"the none row must be retracted, got {:?}",
		out.diffs
	);
	assert_eq!(entry_groups(&op, &mut txn).len(), 1, "only the value entry may remain");
	assert_eq!(
		op.sample().expect("distinct reports a sample").drops,
		DropCounts {
			removes_of_forgotten_distinct: Some(0),
			..DropCounts::default()
		}
	);
}

#[test]
fn nones_of_different_inner_types_in_an_any_key_are_separate_entries() {
	// an any key keeps each none's own inner type, so none of int32, none of utf8 and a plain none never merge.
	let engine = TestEngine::new();
	let routines = engine.executor().routines.clone();
	let rc = RuntimeContext::builder(Spawner::inline()).clock(engine.clock().clone()).build();
	let mut op = DistinctOperator::new(
		Some(any_layout()),
		OperatorId(9),
		Vec::new(),
		routines,
		rc,
		Arc::new(FlowContext::default()),
	)
	.expect("the distinct operator must build");
	let operator = op.plan.operator;
	let mut txn = engine.flow_txn().catalog(engine.catalog()).deferred();

	let out = op
		.apply(
			&mut host(&mut txn, operator),
			any_change(
				vec![
					(Value::none_of(ValueType::Int32), 1),
					(Value::none_of(ValueType::Utf8), 2),
					(Value::none(), 3),
					(Value::none_of(ValueType::Int32), 4),
				],
				false,
			),
		)
		.unwrap();
	assert_eq!(entry_groups(&op, &mut txn).len(), 4, "distinct keeps one entry row per source row");
	let inserted: usize = out
		.diffs
		.iter()
		.map(|diff| match diff {
			Diff::Insert {
				post,
				..
			} => post.len(),
			other => panic!("a first sighting must only insert, got {other:?}"),
		})
		.sum();
	assert_eq!(inserted, 3, "three inner types publish three rows, the repeat of none of int32 publishes nothing");
}
