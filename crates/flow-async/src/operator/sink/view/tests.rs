// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{slice, sync::Arc};

use postcard::from_bytes;
use reifydb_codec::row::{layout::RowLayout, table::EncodedTableRow, view::Row};
use reifydb_core::{
	actors::pending::PendingWrite,
	common::{ChangeVersion, CommitVersion},
	interface::{
		catalog::{
			column::{Column as CatalogColumn, ColumnIndex},
			flow::OperatorId,
			id::{
				column::ColumnId,
				object::{NamespaceId, ViewId},
			},
			ringbuffer::EvictionVisibility,
			view::{TableView, View, ViewKind},
		},
		change::{Change, Diff},
		store::SingleVersionGet,
	},
	key::{any::TaggedKey, catalog::dictionary::DictionaryEntryIndexKey, row::RowKey},
	state::timer::TimerKind,
};
use reifydb_flow::{operator::sink::table::TableSink, txn::FlowGet};
use reifydb_runtime::context::{
	RuntimeContext,
	clock::{Clock, MockClock},
	spawner::Spawner,
	transaction::TransactionContext,
};
use reifydb_test_harness::engine::TestEngine;
use reifydb_testing_flow::rows::{layout_of, rows_of};
use reifydb_transaction::dictionary::{DictionaryAllocatorRegistry, store::SingleDictionaryStore};
use reifydb_value::value::{
	Value,
	constraint::TypeConstraint,
	datetime::DateTime,
	duration::Duration,
	identity::IdentityId,
	row_number::RowNumber,
	system_columns::SystemColumn,
	value_type::{ValueType, type_spec::TypeSpec},
};

use crate::{
	operator::sink::{DurableSink, row_ttl::RowTtl, view::SinkTableViewOperator},
	timer::Timer,
	transaction::{
		FlowTransaction,
		deferred::{DeferredTransaction, tests::StorageCounts},
		tests::FlowTxn,
	},
};

const T0: i64 = 1_000_000_000_000;

const HOUR: i64 = 3_600 * 1_000_000_000;

fn system_ctx() -> Arc<TransactionContext> {
	Arc::new(TransactionContext::system(RuntimeContext::testing(0, 0)))
}

fn test_view_def() -> View {
	View::Table(TableView {
		id: ViewId(1),
		namespace: NamespaceId(1),
		name: "v".to_string(),
		kind: ViewKind::Deferred,
		columns: vec![CatalogColumn {
			id: ColumnId(1),
			name: "v".to_string(),
			constraint: TypeConstraint::of(ValueType::Float64),
			properties: vec![],
			index: ColumnIndex(0),
			auto_increment: false,
			dictionary_id: None,
		}],
		primary_key: None,
		partition_by: vec![],
		sort: vec![],
	})
}

fn test_sink() -> TableSink {
	TableSink::new(
		OperatorId(1),
		test_view_def(),
		"ns::view".to_string(),
		RuntimeContext::builder(Spawner::inline()).clock(Clock::Mock(MockClock::from_millis(0))).build(),
	)
}

fn input_layout() -> RowLayout {
	layout_of(&[
		("v", TypeSpec::bare(ValueType::Float64)),
		(SystemColumn::RowNumbers.name(), TypeSpec::bare(ValueType::Uint64)),
		(SystemColumn::CreatedAt.name(), TypeSpec::bare(ValueType::DateTime)),
		(SystemColumn::UpdatedAt.name(), TypeSpec::bare(ValueType::DateTime)),
		(SystemColumn::Time.name(), TypeSpec::bare(ValueType::DateTime)),
	])
}

fn one_row(v: f64, ts_nanos: i64) -> Vec<Row> {
	numbered_row(1, v, ts_nanos)
}

fn numbered_row(row: u64, v: f64, ts_nanos: i64) -> Vec<Row> {
	let layout = input_layout();
	let stamp = Value::DateTime(DateTime::from_nanos(ts_nanos));
	rows_of(
		&layout,
		vec![vec![
			("v", Value::float64(v)),
			(SystemColumn::RowNumbers.name(), Value::Uint64(row)),
			(SystemColumn::CreatedAt.name(), stamp.clone()),
			(SystemColumn::UpdatedAt.name(), stamp.clone()),
			(SystemColumn::Time.name(), stamp),
		]],
	)
}

fn commit_flow_pending(engine: &TestEngine, txn: &mut DeferredTransaction) {
	let pending = txn.take_pending();
	let mut cmd = engine.begin_admin(IdentityId::system()).unwrap();
	for (key, pw) in pending.iter_sorted() {
		let key = TaggedKey::decode(key).unwrap();
		match pw {
			PendingWrite::Set(v) => cmd.set(vec![(key.clone(), v.clone())]).unwrap(),
			PendingWrite::Remove {
				..
			} => cmd.remove(vec![(key.clone(), None)]).unwrap(),
		};
	}
	cmd.commit().unwrap();
}

fn stored_view_bytes(engine: &TestEngine, rn: u64) -> EncodedTableRow {
	let key = RowKey::new(test_view_def().storage_id(), RowNumber(rn));
	let query = engine.inner().multi().begin_query(engine.inner().multi().generate_transaction_id()).unwrap();
	EncodedTableRow::from(
		query.get(&system_ctx(), &[key.clone().into()])
			.unwrap()
			.pop()
			.flatten()
			.expect("the view row must exist")
			.bytes()
			.clone(),
	)
}

#[test]
fn a_view_insert_and_a_cached_update_and_remove_make_no_store_read() {
	let engine = TestEngine::new();
	let mut sink = test_sink();
	let change = |diff| {
		Change::from_flow(
			OperatorId(1),
			ChangeVersion::from(CommitVersion(1)),
			vec![diff],
			DateTime::from_nanos(0),
		)
	};
	for diff in [
		Diff::insert(one_row(1.0, 1_000)),
		Diff::update(one_row(1.0, 1_000), one_row(2.0, 5_000)),
		Diff::remove(one_row(2.0, 5_000)),
	] {
		let mut txn = engine.flow_txn().clock_millis(0).deferred();
		sink.apply(&mut txn, &input_layout(), change(diff)).unwrap();
		assert_eq!(txn.storage_counts, StorageCounts::default());
		commit_flow_pending(&engine, &mut txn);
	}
}

#[test]
fn update_preserves_created_at_from_the_operator_cache_and_falls_back_after_rebuild() {
	let engine = TestEngine::new();
	let mut sink = test_sink();

	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	sink.apply(
		&mut txn,
		&input_layout(),
		Change::from_flow(
			OperatorId(1),
			ChangeVersion::from(CommitVersion(1)),
			vec![Diff::insert(one_row(1.0, 1_000))],
			DateTime::from_nanos(0),
		),
	)
	.unwrap();
	commit_flow_pending(&engine, &mut txn);
	assert_eq!(stored_view_bytes(&engine, 1).created_at(), DateTime::from_nanos(1_000));

	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	sink.apply(
		&mut txn,
		&input_layout(),
		Change::from_flow(
			OperatorId(1),
			ChangeVersion::from(CommitVersion(2)),
			vec![Diff::update(one_row(1.0, 1_000), one_row(2.0, 5_000))],
			DateTime::from_nanos(0),
		),
	)
	.unwrap();
	commit_flow_pending(&engine, &mut txn);
	let stored = stored_view_bytes(&engine, 1);
	assert_eq!(stored.created_at(), DateTime::from_nanos(1_000), "created_at must survive the cached update");
	assert_eq!(stored.updated_at(), DateTime::from_nanos(5_000), "updated_at must advance on every update");

	let mut rebuilt = test_sink();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	rebuilt.apply(
		&mut txn,
		&input_layout(),
		Change::from_flow(
			OperatorId(1),
			ChangeVersion::from(CommitVersion(3)),
			vec![Diff::update(one_row(2.0, 5_000), one_row(3.0, 9_000))],
			DateTime::from_nanos(0),
		),
	)
	.unwrap();
	commit_flow_pending(&engine, &mut txn);
	let stored = stored_view_bytes(&engine, 1);
	assert_eq!(stored.created_at(), DateTime::from_nanos(1_000), "created_at must survive the fallback path too");
	assert_eq!(stored.updated_at(), DateTime::from_nanos(9_000));
}

#[test]
fn a_cold_registry_seeds_past_every_durable_id_and_never_clobbers() {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE DICTIONARY test::syms FOR utf8 AS uint16");

	let engine = t.inner();
	let catalog = engine.catalog();
	let namespace =
		catalog.cache().find_namespace_by_name_at("test", CommitVersion(u64::MAX)).expect("namespace test");
	let dictionary = catalog
		.cache()
		.find_dictionary_by_name_at(namespace.id(), "syms", CommitVersion(u64::MAX))
		.expect("dictionary syms");

	let intern = |value: &str| -> u128 {
		let registry = DictionaryAllocatorRegistry::new(Arc::new(SingleDictionaryStore::new(
			system_ctx(),
			engine.single().clone(),
		)));
		registry.intern_batch(&dictionary, &[Value::Utf8(value.to_string())]).unwrap().remove(0).id.to_u128()
	};

	let sol_id = intern("sol");
	let usdc_id = intern("usdc");
	assert_ne!(sol_id, usdc_id, "distinct strings must intern to distinct ids");

	let wsol_id = intern("wsol");
	assert_ne!(wsol_id, sol_id, "wsol must not reuse sol's id (would overwrite sol's entry)");
	assert_ne!(wsol_id, usdc_id, "wsol must not reuse usdc's id (would overwrite usdc's entry)");

	let decode = |id: u128| -> String {
		let key = DictionaryEntryIndexKey::encoded(dictionary.id, id);
		let store = engine.single().read_store();
		let row = SingleVersionGet::get(&store, &system_ctx(), slice::from_ref(&key))
			.unwrap()
			.pop()
			.flatten()
			.expect("index entry present");
		match from_bytes::<Value>(&row.bytes).unwrap() {
			Value::Utf8(s) => s,
			other => panic!("expected Utf8, got {:?}", other),
		}
	};
	assert_eq!(decode(sol_id), "sol", "sol's dictionary entry was overwritten");
	assert_eq!(decode(usdc_id), "usdc", "usdc's dictionary entry was overwritten");
	assert_eq!(decode(wsol_id), "wsol");
}

#[test]
fn a_row_updated_after_its_number_was_given_up_still_expires() {
	// The created_at cache says which rows are stored, so a number left in it gets no expiry and stays forever.
	let later = T0 + HOUR / 2;
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	let ttl = RowTtl::new(
		OperatorId(1),
		ViewId(1),
		Duration::from_hours(1).unwrap(),
		EvictionVisibility::Visible,
		false,
	);
	let timer = |due| Timer {
		due: DateTime::from_nanos(due),
		kind: TimerKind::RowTtl,
		key: ttl.timer_key(None),
	};
	let (first, second) = (timer(T0 + HOUR), timer(later + HOUR));
	let mut sink = SinkTableViewOperator::new(test_sink().with_input_layout(Some(input_layout())), ttl);
	let change = |diff| {
		Change::from_flow(
			OperatorId(1),
			ChangeVersion::from(CommitVersion(1)),
			vec![diff],
			DateTime::from_nanos(0),
		)
	};
	let keys = [1, 2].map(|row| RowKey::encoded(test_view_def().storage_id(), RowNumber(row)));

	sink.apply(&mut txn, change(Diff::insert(numbered_row(1, 1.0, T0)))).unwrap();
	sink.apply(&mut txn, change(Diff::update(numbered_row(1, 1.0, T0), numbered_row(2, 2.0, later)))).unwrap();
	assert!(sink.on_timer(&mut txn, first).unwrap().is_none(), "precondition: row 1 is gone and row 2 is not due");

	sink.apply(&mut txn, change(Diff::update(numbered_row(1, 1.0, T0), numbered_row(1, 3.0, later)))).unwrap();
	let stored = txn.get(&keys).unwrap();
	assert!(stored.iter().all(Option::is_some), "precondition: both rows must be in the view");

	assert!(sink.on_timer(&mut txn, second).unwrap().is_some(), "both rows are due");
	let stored = txn.get(&keys).unwrap();
	assert!(stored.iter().all(Option::is_none), "no row may outlive its ttl: {stored:?}");
}
