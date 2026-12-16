// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_core::{
	common::{ChangeVersion, CommitVersion},
	interface::{
		catalog::{
			column::{Column, ColumnIndex},
			dictionary::Dictionary,
			id::{
				column::ColumnId,
				object::{NamespaceId, ViewId},
			},
			namespace::Namespace,
			object::ObjectId,
			partition::PartitionColumn,
			ringbuffer::EvictionVisibility,
			view::{SeriesView, ViewKind},
		},
		resolved::ResolvedNamespace,
	},
	key::partition::PartitionKey,
	state::timer::TimerKind,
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
		duration::Duration,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};

use super::*;
use crate::{
	operator::sink::tests::{emit_sym_column, emit_syms, rendered_emits},
	transaction::{deferred::tests::StorageCounts, tests::FlowTxn},
};

const HOUR_NANOS: i64 = 3_600 * 1_000_000_000;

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
			constraint: TypeConstraint::of(ValueType::Int32),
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

fn region_sink_with_ttl() -> SinkSeriesViewOperator {
	let key = SeriesKey::Integer {
		column: "k".to_string(),
	};
	let column = |id: u64, name: &str, ty: ValueType| Column {
		id: ColumnId(id),
		name: name.to_string(),
		constraint: TypeConstraint::of(ty),
		properties: vec![],
		index: ColumnIndex(id as u8 - 1),
		auto_increment: false,
		dictionary_id: None,
	};
	let def = View::Series(SeriesView {
		id: ViewId(1),
		namespace: NamespaceId(1),
		name: "s".to_string(),
		kind: ViewKind::Deferred,
		columns: vec![column(1, "region", ValueType::Utf8), column(2, "k", ValueType::Int32)],
		primary_key: None,
		partition_by: vec![PartitionColumn::stored("region")],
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
		vec![PartitionColumn::stored("region")],
		RuntimeContext::builder(Spawner::inline()).clock(Clock::Mock(MockClock::from_millis(0))).build(),
	)
	.with_input_layout(Some(region_layout()))
	.with_row_ttl(RowTtl::new(
		OperatorId(1),
		ViewId(1),
		Duration::from_hours(1).unwrap(),
		EvictionVisibility::Visible,
		true,
	))
}

fn region_layout() -> RowLayout {
	layout_of(&[
		("region", TypeSpec::bare(ValueType::Utf8)),
		("k", TypeSpec::bare(ValueType::Int32)),
		(SystemColumn::RowNumbers.name(), TypeSpec::bare(ValueType::Uint64)),
		(SystemColumn::CreatedAt.name(), TypeSpec::bare(ValueType::DateTime)),
		(SystemColumn::UpdatedAt.name(), TypeSpec::bare(ValueType::DateTime)),
		(SystemColumn::Time.name(), TypeSpec::bare(ValueType::DateTime)),
	])
}

fn region_row(region: &str, key: i32, row: u64, time: i64) -> Vec<Row> {
	let layout = region_layout();
	let stamp = Value::DateTime(DateTime::from_nanos(time));
	rows_of(
		&layout,
		vec![vec![
			("region", Value::Utf8(region.to_string())),
			("k", Value::Int32(key)),
			(SystemColumn::RowNumbers.name(), Value::Uint64(row)),
			(SystemColumn::CreatedAt.name(), stamp.clone()),
			(SystemColumn::UpdatedAt.name(), stamp.clone()),
			(SystemColumn::Time.name(), stamp),
		]],
	)
}

#[test]
fn a_series_view_partition_whose_last_row_expires_loses_its_registry_row_until_it_is_written_again() {
	let engine = TestEngine::new();
	let mut sink = region_sink_with_ttl();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	DurableSink::apply(&mut sink, &mut txn, change(Diff::insert(region_row("us", 1, 1, 0)))).unwrap();
	let partition = sink.verified_partitions.iter().next().expect("a written partition must be verified").clone();
	let registry = PartitionKey::encoded(ObjectId::from(sink.storage), partition.clone());
	assert!(txn.get(&[registry.clone()]).unwrap()[0].is_some(), "a written partition must be registered");

	let timer = Timer {
		due: DateTime::from_nanos(HOUR_NANOS),
		kind: TimerKind::RowTtl,
		key: sink.row_ttl.as_ref().unwrap().timer_key(&Some(partition)),
	};
	let cut = DurableSink::on_timer(&mut sink, &mut txn, timer).unwrap();

	assert!(cut.is_some(), "the expired row must be cut");
	assert_eq!(
		txn.get(&[registry.clone()]).unwrap(),
		vec![None],
		"an emptied partition must lose its registry row"
	);
	assert!(sink.verified_partitions.is_empty(), "an emptied partition must leave the verified cache");

	DurableSink::apply(&mut sink, &mut txn, change(Diff::insert(region_row("us", 2, 2, HOUR_NANOS)))).unwrap();
	assert!(txn.get(&[registry]).unwrap()[0].is_some(), "the next write must register the partition again");
}

fn sym_series(dictionary: &Dictionary) -> SinkSeriesViewOperator {
	let key = SeriesKey::Integer {
		column: "k".to_string(),
	};
	let k = Column {
		id: ColumnId(1),
		name: "k".to_string(),
		constraint: TypeConstraint::of(ValueType::Int32),
		properties: vec![],
		index: ColumnIndex(0),
		auto_increment: false,
		dictionary_id: None,
	};
	let def = View::Series(SeriesView {
		id: ViewId(1),
		namespace: NamespaceId(1),
		name: "s".to_string(),
		kind: ViewKind::Deferred,
		columns: vec![k, emit_sym_column(2, 1, dictionary)],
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
	.with_input_layout(Some(sym_layout()))
}

fn sym_layout() -> RowLayout {
	layout_of(&[
		("k", TypeSpec::bare(ValueType::Int32)),
		("sym", TypeSpec::bare(ValueType::Utf8)),
		(SystemColumn::RowNumbers.name(), TypeSpec::bare(ValueType::Uint64)),
		(SystemColumn::CreatedAt.name(), TypeSpec::bare(ValueType::DateTime)),
		(SystemColumn::UpdatedAt.name(), TypeSpec::bare(ValueType::DateTime)),
		(SystemColumn::Time.name(), TypeSpec::bare(ValueType::DateTime)),
	])
}

fn sym_row(sym: &str, time: i64) -> Vec<Row> {
	let stamp = Value::DateTime(DateTime::from_nanos(time));
	rows_of(
		&sym_layout(),
		vec![vec![
			("k", Value::Int32(1)),
			("sym", Value::Utf8(sym.to_string())),
			(SystemColumn::RowNumbers.name(), Value::Uint64(1)),
			(SystemColumn::CreatedAt.name(), stamp.clone()),
			(SystemColumn::UpdatedAt.name(), stamp.clone()),
			(SystemColumn::Time.name(), stamp),
		]],
	)
}

#[test]
fn a_capturing_series_view_gets_the_emitted_rows_of_every_diff_kind() {
	// A fused reader must get exactly the rows a series view captured before the emit build became lazy.
	let engine = TestEngine::new();
	let dictionary = emit_syms(&engine);
	let mut sink = sym_series(&dictionary);
	let mut txn = engine.flow_txn().catalog(engine.catalog()).clock_millis(0).deferred();
	txn.capture_emits();
	for diff in [
		Diff::insert(sym_row("sol", 1_000)),
		Diff::update(sym_row("sol", 1_000), sym_row("usdc", 5_000)),
		Diff::remove(sym_row("usdc", 5_000)),
	] {
		DurableSink::apply(&mut sink, &mut txn, change(diff)).unwrap();
	}
	let emitted = txn.take_emits(ViewId(1));
	assert_eq!(
		rendered_emits(sink.view.def(), &emitted),
		vec![
			"insert k=1 sym=1 #rownum=1 #created_at=1970-01-01T00:00:00.000001000Z #updated_at=1970-01-01T00:00:00.000001000Z #time=1970-01-01T00:00:00.000001000Z #commit_version=none",
			"update pre k=1 sym=1 #rownum=1 #created_at=1970-01-01T00:00:00.000001000Z #updated_at=1970-01-01T00:00:00.000001000Z #time=1970-01-01T00:00:00.000001000Z #commit_version=none",
			"update post k=1 sym=2 #rownum=1 #created_at=1970-01-01T00:00:00.000005000Z #updated_at=1970-01-01T00:00:00.000005000Z #time=1970-01-01T00:00:00.000005000Z #commit_version=none",
			"remove k=1 sym=2 #rownum=1 #created_at=1970-01-01T00:00:00.000005000Z #updated_at=1970-01-01T00:00:00.000005000Z #time=1970-01-01T00:00:00.000005000Z #commit_version=none",
		]
	);
}

#[test]
fn a_non_capturing_series_view_update_builds_no_emitted_rows() {
	// The pre row dictionary lookup only feeds the emitted rows, so it must run exactly when a reader captures
	// them.
	let engine = TestEngine::new();
	let dictionary = emit_syms(&engine);
	let mut sink = sym_series(&dictionary);
	let mut txn = engine.flow_txn().catalog(engine.catalog()).clock_millis(0).deferred();
	DurableSink::apply(&mut sink, &mut txn, change(Diff::insert(sym_row("sol", 1_000)))).unwrap();
	let never_interned = || change(Diff::update(sym_row("ghost", 1_000), sym_row("usdc", 5_000)));

	DurableSink::apply(&mut sink, &mut txn, never_interned())
		.expect("a non-capturing update must not look up its pre rows in the dictionary");
	assert!(txn.emitted, "a non-capturing update must still mark the transaction emitted");

	txn.capture_emits();
	let err = DurableSink::apply(&mut sink, &mut txn, never_interned())
		.expect_err("a capturing update must look up its pre rows in the dictionary");
	assert_eq!(err.code, "FLOW_088", "expected FLOW_088, got {:?}: {}", err.code, err.message);
}
