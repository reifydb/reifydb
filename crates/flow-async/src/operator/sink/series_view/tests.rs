// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_core::{
	common::{ChangeVersion, CommitVersion},
	interface::{
		catalog::{
			column::{Column, ColumnIndex},
			id::{
				column::ColumnId,
				object::{NamespaceId, ViewId},
			},
			namespace::Namespace,
			view::{SeriesView, ViewKind},
		},
		resolved::ResolvedNamespace,
	},
};
use reifydb_flow::txn::FlowGet;
use reifydb_runtime::context::{
	clock::{Clock, MockClock},
	spawner::Spawner,
};
use reifydb_test_harness::engine::TestEngine;
use reifydb_testing_flow::rows::{layout_of, rows_of};
use reifydb_value::{
	fragment::Fragment,
	value::{
		constraint::TypeConstraint,
		datetime::DateTime,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};

use super::*;
use crate::transaction::{deferred::tests::StorageCounts, tests::FlowTxn};

fn sink() -> SinkSeriesViewOperator {
	let key = SeriesKey::Integer {
		column: "k".to_string(),
	};
	let def = View::Series(SeriesView {
		id: ViewId(1),
		namespace: NamespaceId(1),
		name: "s".to_string(),
		kind: ViewKind::Deferred,
		columns: vec![Column {
			id: ColumnId(1),
			name: "k".to_string(),
			constraint: TypeConstraint::unconstrained(ValueType::Int32),
			properties: vec![],
			index: ColumnIndex(0),
			auto_increment: false,
			dictionary_id: None,
		}],
		primary_key: None,
		partition_by: vec![],
		key: key.clone(),
		tag: None,
		sort: vec![],
	});
	let namespace = Namespace::Local {
		id: NamespaceId(1),
		name: "n".to_string(),
		local_name: "n".to_string(),
		parent_id: NamespaceId::ROOT,
	};
	let resolved = ResolvedView::new(
		Fragment::internal("s"),
		ResolvedNamespace::new(Fragment::internal("n"), namespace),
		def,
	);
	SinkSeriesViewOperator::new(
		OperatorId(1),
		resolved,
		key,
		vec![],
		RuntimeContext::builder(Spawner::inline()).clock(Clock::Mock(MockClock::from_millis(0))).build(),
	)
	.with_input_layout(Some(input_layout()))
}

fn input_layout() -> RowLayout {
	layout_of(&[
		("k", TypeSpec::bare(ValueType::Int32)),
		(SystemColumn::RowNumbers.name(), TypeSpec::bare(ValueType::Uint64)),
		(SystemColumn::CreatedAt.name(), TypeSpec::bare(ValueType::DateTime)),
		(SystemColumn::UpdatedAt.name(), TypeSpec::bare(ValueType::DateTime)),
		(SystemColumn::Time.name(), TypeSpec::bare(ValueType::DateTime)),
	])
}

fn one_row(key: i32) -> Vec<Row> {
	let layout = input_layout();
	let stamp = Value::DateTime(DateTime::from_nanos(1_000));
	rows_of(
		&layout,
		vec![vec![
			("k", Value::Int32(key)),
			(SystemColumn::RowNumbers.name(), Value::Uint64(1)),
			(SystemColumn::CreatedAt.name(), stamp.clone()),
			(SystemColumn::UpdatedAt.name(), stamp.clone()),
			(SystemColumn::Time.name(), stamp),
		]],
	)
}

fn change(diff: Diff) -> Change {
	Change::from_flow(OperatorId(1), ChangeVersion::from(CommitVersion(1)), vec![diff], DateTime::from_nanos(0))
}

#[test]
fn a_series_view_write_makes_only_the_reads_it_has_always_made() {
	let engine = TestEngine::new();
	let mut sink = sink();
	for (diff, expected) in [
		(Diff::insert(one_row(1)), StorageCounts::default()),
		(
			Diff::update(one_row(1), one_row(2)),
			StorageCounts {
				get_many_calls: 1,
				..StorageCounts::default()
			},
		),
		(Diff::remove(one_row(2)), StorageCounts::default()),
	] {
		let mut txn = engine.flow_txn().clock_millis(0).deferred();
		DurableSink::apply(&mut sink, &mut txn, change(diff)).unwrap();
		assert_eq!(txn.storage_counts, expected);
	}
}

#[test]
fn a_series_view_update_that_moves_the_key_removes_the_old_row_and_keeps_the_new_one() {
	let engine = TestEngine::new();
	let mut sink = sink();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	DurableSink::apply(&mut sink, &mut txn, change(Diff::update(one_row(1), one_row(2)))).unwrap();
	let key = |key: u64| sink.row_address(None, key, 1).encoded();
	assert_eq!(txn.get(&[key(1)]).unwrap(), vec![None]);
	assert!(txn.get(&[key(2)]).unwrap()[0].is_some());
}
