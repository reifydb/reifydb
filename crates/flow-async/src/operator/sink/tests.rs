// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::{
	bytes::EncodedBytes,
	layout::RowLayout,
	shape::{RowFamily, id::RowShapeId, registered::RegisteredRowShape},
	view::Row,
};
use reifydb_core::{
	actors::pending::{Pending, PendingWrite},
	commit::tracker::WriteTracker,
	common::{ChangeVersion, CommitVersion},
	interface::{
		catalog::{
			column::{Column, ColumnIndex, view_layout},
			dictionary::Dictionary,
			flow::OperatorId,
			id::{
				column::ColumnId,
				object::{NamespaceId, ViewId},
			},
			partition::PartitionColumn,
			view::{TableView, View, ViewKind},
		},
		change::{Change, Diff},
	},
	partition::partition_of_exact_values,
	row::row_shape_from_columns,
};
use reifydb_flow::operator::{sink::table::TableSink, source::decode_change};
use reifydb_runtime::context::{
	RuntimeContext,
	clock::{Clock, MockClock},
	spawner::Spawner,
	transaction::TransactionContext,
};
use reifydb_testing::{
	engine::TestEngine,
	flow::rows::{layout_of, row_values, rows_of},
};
use reifydb_transaction::{
	dictionary::{DictionaryAllocatorRegistry, store::SingleDictionaryStore},
	interceptor::interceptors::Interceptors,
};
use reifydb_value::value::{
	Value,
	constraint::{Constraint, TypeConstraint},
	datetime::DateTime,
	dictionary::{DictionaryEntryId, DictionaryId},
	identity::IdentityId,
	system_columns::SystemColumn,
	value_type::{ValueType, field::FieldType, type_spec::TypeSpec},
};

use super::DurableSink;
use crate::{
	operator::host::TxnHostContext,
	transaction::{DeferredParams, deferred::DeferredTransaction, substrate::FlowSubstrate},
};

const HOUR_NANOS: i64 = 3_600 * 1_000_000_000;

fn system_ctx() -> Arc<TransactionContext> {
	Arc::new(TransactionContext::system(RuntimeContext::testing(0, 0)))
}

fn flow_txn(engine: &TestEngine, registry: &DictionaryAllocatorRegistry) -> DeferredTransaction {
	let parent = engine.begin_admin(IdentityId::system()).unwrap();
	let version = parent.version();
	DeferredTransaction::new(DeferredParams {
		ctx: system_ctx(),
		version,
		pending: Pending::new(),
		query: Some(parent.multi.begin_query(parent.multi.generate_transaction_id()).unwrap()),
		state_query: Some(parent.multi.begin_query(parent.multi.generate_transaction_id()).unwrap()),
		catalog: engine.inner().catalog().clone(),
		interceptors: Interceptors::new(),
		clock: Clock::Mock(MockClock::from_millis(0)),
		substrate: FlowSubstrate::with_dictionary(
			registry.clone(),
			engine.inner().operator_state(),
			WriteTracker::detached(),
		),
		lookup: None,
	})
}

fn dictionary_column(dictionary: &Dictionary, entry_id: DictionaryEntryId) -> (RowLayout, Vec<Row>) {
	dictionary_column_with_id(dictionary.id, entry_id)
}

fn dictionary_column_with_id(dictionary: DictionaryId, entry_id: DictionaryEntryId) -> (RowLayout, Vec<Row>) {
	dictionary_columns(&[("m", dictionary, entry_id)])
}

fn dictionary_columns(columns: &[(&str, DictionaryId, DictionaryEntryId)]) -> (RowLayout, Vec<Row>) {
	let typed = FieldType::from;
	let stamp = Value::DateTime(DateTime::from_nanos(1));
	let mut fields: Vec<(String, FieldType)> = columns
		.iter()
		.map(|&(name, dictionary, _)| {
			(
				name.to_string(),
				FieldType {
					dictionary_id: Some(dictionary),
					..typed(ValueType::dictionary_id(TypeSpec::bare(ValueType::Utf8)))
				},
			)
		})
		.collect();
	let mut values: Vec<Value> = columns
		.iter()
		.map(|&(_, _, entry_id)| Value::dictionary_id(entry_id, TypeSpec::bare(ValueType::Utf8)))
		.collect();
	for (system, value_type, value) in [
		(SystemColumn::RowNumbers, ValueType::Uint64, Value::Uint64(1)),
		(SystemColumn::Time, ValueType::DateTime, stamp.clone()),
	] {
		fields.push((system.name().to_string(), typed(value_type)));
		values.push(value);
	}
	(RowLayout::overlay(fields).unwrap(), vec![Row::new(Default::default(), values.into())])
}

fn first_value(layout: &RowLayout, change: &Change) -> Value {
	row_values(layout, change.diffs[0].post().unwrap(), "m").remove(0)
}

#[test]
fn dictionary_decode_is_served_from_the_cache_across_transactions() {
	let engine = TestEngine::new();
	engine.admin("CREATE NAMESPACE test");
	engine.admin("CREATE DICTIONARY test::syms FOR utf8 AS uint16");
	let catalog = engine.inner().catalog();
	let namespace = catalog.cache().find_namespace_by_name_at("test", CommitVersion(u64::MAX)).expect("namespace");
	let dictionary = catalog
		.cache()
		.find_dictionary_by_name_at(namespace.id(), "syms", CommitVersion(u64::MAX))
		.expect("dictionary syms");

	let single = engine.begin_admin(IdentityId::system()).unwrap().single.clone();

	let entry_id = {
		let registry = DictionaryAllocatorRegistry::new(Arc::new(SingleDictionaryStore::new(
			system_ctx(),
			single.clone(),
		)));
		registry.intern_batch(&dictionary, &[Value::Utf8("sol".to_string())]).unwrap().remove(0).id
	};

	let decode_store = Arc::new(SingleDictionaryStore::new(system_ctx(), single));
	let decode_registry = DictionaryAllocatorRegistry::new(decode_store.clone());
	{
		let mut txn = flow_txn(&engine, &decode_registry);
		let (layout, rows) = dictionary_column(&dictionary, entry_id);
		let before = decode_store.read_count();
		let (decoded, change) =
			decode_change(&mut TxnHostContext::new(&mut txn, OperatorId(1)), &layout, insert(rows))
				.unwrap();
		assert_eq!(
			decode_store.read_count() - before,
			1,
			"a cold decode resolves through exactly one committed-store read"
		);
		assert_eq!(first_value(&decoded, &change), Value::Utf8("sol".to_string()));
	}

	{
		let mut txn = flow_txn(&engine, &decode_registry);
		let (layout, rows) = dictionary_column(&dictionary, entry_id);
		let before = decode_store.read_count();
		let (decoded, change) =
			decode_change(&mut TxnHostContext::new(&mut txn, OperatorId(1)), &layout, insert(rows))
				.unwrap();
		assert_eq!(
			decode_store.read_count() - before,
			0,
			"a repeat decode in a later transaction must be served from the registry cache"
		);
		assert_eq!(first_value(&decoded, &change), Value::Utf8("sol".to_string()));
	}
}

#[test]
fn a_dictionary_column_whose_dictionary_is_gone_fails_the_decode() {
	let engine = TestEngine::new();
	let single = engine.begin_admin(IdentityId::system()).unwrap().single.clone();
	let registry = DictionaryAllocatorRegistry::new(Arc::new(SingleDictionaryStore::new(system_ctx(), single)));
	let mut txn = flow_txn(&engine, &registry);

	let (layout, rows) = dictionary_column_with_id(DictionaryId(9999), DictionaryEntryId::U16(1));
	let change = insert(rows);
	let err = decode_change(&mut TxnHostContext::new(&mut txn, OperatorId(1)), &layout, change)
		.expect_err("a dictionary missing from the catalog must fail the decode");

	assert_eq!(err.code, "FLOW_037", "expected FLOW_037, got {:?}: {}", err.code, err.message);
	assert!(err.message.contains("9999"), "the error must name the missing dictionary: {}", err.message);
}

fn dictionary_sink(dictionary: &Dictionary, input: &RowLayout) -> TableSink {
	dictionary_sink_of(&[("m", dictionary)], input)
}

fn dictionary_sink_of(columns: &[(&str, &Dictionary)], input: &RowLayout) -> TableSink {
	let view = View::Table(TableView {
		id: ViewId(1),
		namespace: NamespaceId(1),
		name: "v".to_string(),
		kind: ViewKind::Deferred,
		columns: columns
			.iter()
			.enumerate()
			.map(|(index, &(name, dictionary))| Column {
				id: ColumnId(index as u64 + 1),
				name: name.to_string(),
				constraint: TypeConstraint::with_constraint(
					ValueType::Utf8,
					Constraint::Dictionary(dictionary.id, dictionary.id_type.clone()),
				),
				properties: vec![],
				index: ColumnIndex(index as u8),
				auto_increment: false,
				dictionary_id: Some(dictionary.id),
			})
			.collect(),
		row_shape: RowShapeId(1),
		primary_key: None,
		partition_by: vec![],
		sort: vec![],
	});
	let shape = RegisteredRowShape::new(row_shape_from_columns(RowFamily::Table, view.columns()), RowShapeId(1));
	TableSink::new(
		OperatorId(1),
		view,
		"ns::view".to_string(),
		shape,
		RuntimeContext::builder(Spawner::inline()).clock(Clock::Mock(MockClock::from_millis(0))).build(),
	)
	.with_input_layout(Some(input.clone()))
}

fn insert(rows: Vec<Row>) -> Change {
	Change::from_flow(
		OperatorId(1),
		ChangeVersion::from(CommitVersion(1)),
		vec![Diff::insert(rows)],
		DateTime::from_nanos(0),
	)
}

fn stored(txn: &DeferredTransaction) -> Vec<EncodedBytes> {
	txn.pending
		.rows_ordered()
		.filter_map(|(_, write)| match write {
			PendingWrite::Set(bytes) => Some(bytes.clone()),
			PendingWrite::Remove {
				..
			} => None,
		})
		.collect()
}

fn syms(engine: &TestEngine, name: &str) -> Dictionary {
	engine.admin(&format!("CREATE DICTIONARY test::{name} FOR utf8 AS uint16"));
	let catalog = engine.inner().catalog();
	let namespace = catalog.cache().find_namespace_by_name_at("test", CommitVersion(u64::MAX)).expect("namespace");
	catalog.cache().find_dictionary_by_name_at(namespace.id(), name, CommitVersion(u64::MAX)).expect("dictionary")
}

fn interned(engine: &TestEngine, dictionary: &Dictionary, values: &[&str]) -> Vec<DictionaryEntryId> {
	let single = engine.begin_admin(IdentityId::system()).unwrap().single.clone();
	let registry = DictionaryAllocatorRegistry::new(Arc::new(SingleDictionaryStore::new(system_ctx(), single)));
	let values: Vec<Value> = values.iter().map(|value| Value::Utf8(value.to_string())).collect();
	registry.intern_batch(dictionary, &values).unwrap().into_iter().map(|entry| entry.id).collect()
}

#[test]
fn a_view_sink_stores_entry_ids_of_its_own_dictionary_after_one_existence_read() {
	// An id must be checked once per batch, never re-interned and never read once per row.
	let engine = TestEngine::new();
	engine.admin("CREATE NAMESPACE test");
	let dictionary = syms(&engine, "syms");
	let sol = interned(&engine, &dictionary, &["sol"])[0];

	let single = engine.begin_admin(IdentityId::system()).unwrap().single.clone();
	let store = Arc::new(SingleDictionaryStore::new(system_ctx(), single));
	let mut txn = flow_txn(&engine, &DictionaryAllocatorRegistry::new(store.clone()));
	let (layout, rows) = dictionary_column(&dictionary, sol);
	let before = store.read_count();
	DurableSink::apply(&mut dictionary_sink(&dictionary, &layout), &mut txn, insert(rows)).unwrap();

	assert_eq!(store.read_count() - before, 1, "one existence read per column per batch");
	assert_eq!(stored(&txn).len(), 1, "the row is stored");
}

#[test]
fn a_view_sink_stores_an_entry_id_of_another_dictionary_as_its_own_id_for_the_same_value() {
	let engine = TestEngine::new();
	engine.admin("CREATE NAMESPACE test");
	let source = syms(&engine, "source");
	let target = syms(&engine, "target");
	let foreign = interned(&engine, &source, &["usdc", "sol"])[1];
	let own = interned(&engine, &target, &["sol"])[0];
	assert_ne!(foreign.to_u128(), own.to_u128(), "precondition: the two dictionaries give sol different ids");

	let registry = DictionaryAllocatorRegistry::new(Arc::new(SingleDictionaryStore::new(
		system_ctx(),
		engine.begin_admin(IdentityId::system()).unwrap().single.clone(),
	)));
	let mut from_foreign = flow_txn(&engine, &registry);
	let (foreign_layout, foreign_rows) = dictionary_column(&source, foreign);
	DurableSink::apply(&mut dictionary_sink(&target, &foreign_layout), &mut from_foreign, insert(foreign_rows))
		.unwrap();
	let mut from_own = flow_txn(&engine, &registry);
	let (own_layout, own_rows) = dictionary_column(&target, own);
	DurableSink::apply(&mut dictionary_sink(&target, &own_layout), &mut from_own, insert(own_rows)).unwrap();

	assert_eq!(stored(&from_foreign), stored(&from_own), "sol is stored under the target's id either way");
}

#[test]
fn a_view_sink_keeps_ids_only_for_the_column_of_the_same_name_and_dictionary() {
	let engine = TestEngine::new();
	engine.admin("CREATE NAMESPACE test");
	let source = syms(&engine, "source");
	let target = syms(&engine, "target");
	let foreign = interned(&engine, &source, &["usdc", "sol"])[1];
	let own = interned(&engine, &target, &["sol"])[0];
	assert_ne!(foreign.to_u128(), own.to_u128(), "precondition: the two dictionaries give sol different ids");
	let view = [("m", &target), ("n", &source)];

	let registry = DictionaryAllocatorRegistry::new(Arc::new(SingleDictionaryStore::new(
		system_ctx(),
		engine.begin_admin(IdentityId::system()).unwrap().single.clone(),
	)));
	let mut from_foreign = flow_txn(&engine, &registry);
	let (foreign_layout, foreign_m) = dictionary_columns(&[("m", source.id, foreign), ("n", source.id, foreign)]);
	DurableSink::apply(&mut dictionary_sink_of(&view, &foreign_layout), &mut from_foreign, insert(foreign_m))
		.unwrap();
	let mut from_own = flow_txn(&engine, &registry);
	let (own_layout, own_m) = dictionary_columns(&[("m", target.id, own), ("n", source.id, foreign)]);
	DurableSink::apply(&mut dictionary_sink_of(&view, &own_layout), &mut from_own, insert(own_m)).unwrap();

	assert_eq!(stored(&from_foreign), stored(&from_own), "m stores sol under the target's id either way");
}

use std::{collections::HashSet, slice::from_ref};

use reifydb_core::{
	interface::catalog::{id::object::TableId, object::ObjectId, ringbuffer::EvictionVisibility},
	key::partition::PartitionKey,
	state::timer::TimerKind,
};
use reifydb_flow::{
	operator::sink::partition::{forget_partition, resolve_partitions_flow},
	txn::FlowGet,
};
use reifydb_value::value::{duration::Duration, partition::Partition};

use super::{row_ttl::RowTtl, view::SinkTableViewOperator};
use crate::{timer::Timer, transaction::tests::FlowTxn};

fn txn() -> DeferredTransaction {
	let engine = TestEngine::new();
	engine.flow_txn().clock_millis(0).deferred()
}

#[test]
#[allow(clippy::disallowed_methods)]
fn two_values_never_share_a_partition_so_each_gets_its_own_registry_row() {
	let mut txn = txn();
	let mut verified: HashSet<Partition> = HashSet::new();
	let object = ObjectId::table(TableId(1));
	let partition = partition_of_exact_values(&[Value::Utf8("sol".to_string())]).unwrap();
	let other = partition_of_exact_values(&[Value::Utf8("usdc".to_string())]).unwrap();
	assert_ne!(partition, other, "two values must never share one partition key");

	resolve_partitions_flow(&mut txn, object, from_ref(&partition), &mut verified).unwrap();
	assert!(registered(&mut txn, object, partition.clone()));
	assert!(!registered(&mut txn, object, other.clone()), "a value must not be registered before it is written");

	resolve_partitions_flow(&mut txn, object, &[partition.clone(), other.clone()], &mut verified).unwrap();
	assert!(registered(&mut txn, object, partition.clone()), "a verified partition must keep its registry row");
	assert!(registered(&mut txn, object, other.clone()), "a new value must get its own registry row");
	assert_eq!(verified, HashSet::from([partition, other]));
}

fn registered(txn: &mut DeferredTransaction, object: ObjectId, partition: Partition) -> bool {
	txn.get(&[PartitionKey::encoded(object, partition)]).unwrap().pop().flatten().is_some()
}

#[test]
#[allow(clippy::disallowed_methods)]
fn a_forgotten_partition_loses_its_registry_row_and_is_registered_again_by_the_next_write() {
	let mut txn = txn();
	let mut verified: HashSet<Partition> = HashSet::new();
	let object = ObjectId::table(TableId(1));
	let partition = partition_of_exact_values(&[Value::Utf8("sol".to_string())]).unwrap();
	let other = partition_of_exact_values(&[Value::Utf8("usdc".to_string())]).unwrap();
	resolve_partitions_flow(&mut txn, object, &[partition.clone(), other.clone()], &mut verified).unwrap();
	assert!(registered(&mut txn, object, partition.clone()));

	forget_partition(&mut txn, object, partition.clone(), &mut verified).unwrap();

	assert!(!registered(&mut txn, object, partition.clone()), "a forgotten partition must lose its registry row");
	assert!(!verified.contains(&partition), "a forgotten partition must leave the verified cache");
	assert!(registered(&mut txn, object, other.clone()), "another partition must keep its registry row");
	assert!(verified.contains(&other), "another partition must stay verified");

	resolve_partitions_flow(&mut txn, object, from_ref(&partition), &mut verified).unwrap();
	assert!(registered(&mut txn, object, partition), "the next write must register the partition again");
}

fn hour_row_ttl() -> RowTtl {
	RowTtl::new(OperatorId(1), ViewId(1), Duration::from_hours(1).unwrap(), EvictionVisibility::Visible, true)
}

fn region_view_sink() -> SinkTableViewOperator {
	let view = View::Table(TableView {
		id: ViewId(1),
		namespace: NamespaceId(1),
		name: "v".to_string(),
		kind: ViewKind::Deferred,
		columns: vec![Column {
			id: ColumnId(1),
			name: "region".to_string(),
			constraint: TypeConstraint::of(ValueType::Utf8),
			properties: vec![],
			index: ColumnIndex(0),
			auto_increment: false,
			dictionary_id: None,
		}],
		row_shape: RowShapeId(1),
		primary_key: None,
		partition_by: vec![PartitionColumn::stored("region")],
		sort: vec![],
	});
	let shape = RegisteredRowShape::new(row_shape_from_columns(RowFamily::Table, view.columns()), RowShapeId(1));
	let sink = TableSink::new(
		OperatorId(1),
		view,
		"ns::view".to_string(),
		shape,
		RuntimeContext::builder(Spawner::inline()).clock(Clock::Mock(MockClock::from_millis(0))).build(),
	)
	.with_input_layout(Some(region_layout()));
	SinkTableViewOperator::new(sink, hour_row_ttl())
}

fn region_layout() -> RowLayout {
	layout_of(&[
		("region", TypeSpec::bare(ValueType::Utf8)),
		(SystemColumn::RowNumbers.name(), TypeSpec::bare(ValueType::Uint64)),
		(SystemColumn::Time.name(), TypeSpec::bare(ValueType::DateTime)),
	])
}

fn region_row(region: &str, row: u64, time: i64) -> Vec<Row> {
	let layout = region_layout();
	let stamp = Value::DateTime(DateTime::from_nanos(time));
	rows_of(
		&layout,
		vec![vec![
			("region", Value::Utf8(region.to_string())),
			(SystemColumn::RowNumbers.name(), Value::Uint64(row)),
			(SystemColumn::Time.name(), stamp),
		]],
	)
}

#[test]
fn a_table_view_partition_whose_last_row_expires_loses_its_registry_row_until_it_is_written_again() {
	let mut txn = txn();
	let mut sink = region_view_sink();
	let object = ObjectId::view(ViewId(1));
	let partition = partition_of_exact_values(&[Value::Utf8("us".to_string())]).unwrap();
	DurableSink::apply(&mut sink, &mut txn, insert(region_row("us", 1, 0))).unwrap();
	assert!(registered(&mut txn, object, partition.clone()), "a written partition must be registered");

	let timer = Timer {
		due: DateTime::from_nanos(HOUR_NANOS),
		kind: TimerKind::RowTtl,
		key: hour_row_ttl().timer_key(&Some(partition.clone())),
	};
	let cut = DurableSink::on_timer(&mut sink, &mut txn, timer).unwrap();

	assert!(cut.is_some(), "the expired row must be cut");
	assert!(!registered(&mut txn, object, partition.clone()), "an emptied partition must lose its registry row");

	DurableSink::apply(&mut sink, &mut txn, insert(region_row("us", 2, HOUR_NANOS))).unwrap();
	assert!(registered(&mut txn, object, partition), "the next write must register the partition again");
}

pub(crate) fn emit_syms(engine: &TestEngine) -> Dictionary {
	engine.admin("CREATE NAMESPACE test");
	syms(engine, "emit_syms")
}

pub(crate) fn emit_sym_column(id: u64, index: u8, dictionary: &Dictionary) -> Column {
	Column {
		id: ColumnId(id),
		name: "sym".to_string(),
		constraint: TypeConstraint::with_constraint(
			ValueType::Utf8,
			Constraint::Dictionary(dictionary.id, dictionary.id_type.clone()),
		),
		properties: vec![],
		index: ColumnIndex(index),
		auto_increment: false,
		dictionary_id: Some(dictionary.id),
	}
}

pub(crate) fn rendered_emits(view: &View, diffs: &[Diff]) -> Vec<String> {
	let layout = view_layout(view).unwrap();
	let rows = |side: &str, rows: &[Row]| -> Vec<String> {
		rows.iter()
			.map(|row| {
				// A row backed by stored bytes keeps user columns in its base, so the overlay alone
				// mislabels them.
				let values: Vec<Value> = match row.bases().is_empty() {
					true => row.overlay().to_vec(),
					false => layout.values(row).to_vec(),
				};
				let cells: Vec<String> = layout
					.columns()
					.iter()
					.zip(&values)
					.map(|(column, value)| format!("{}={}", column.name, value))
					.collect();
				format!("{side} {}", cells.join(" "))
			})
			.collect()
	};
	diffs.iter()
		.flat_map(|diff| match diff {
			Diff::Insert {
				post,
				..
			} => rows("insert", post),
			Diff::Update {
				pre,
				post,
				..
			} => [rows("update pre", pre), rows("update post", post)].concat(),
			Diff::Remove {
				pre,
				..
			} => rows("remove", pre),
		})
		.collect()
}
