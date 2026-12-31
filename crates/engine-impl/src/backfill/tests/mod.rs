// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::BTreeSet,
	num::NonZeroU64,
	ops::Deref,
	sync::{Arc, Weak},
};

use reifydb_catalog_api::interceptor::CatalogCacheInterceptor;
use reifydb_catalog_impl::system::ids::vtable::TABLES;
use reifydb_codec::{
	result_set::{ResultSet, rows::Rows},
	row::layout::{RowLayout, rows_layout},
};
use reifydb_core::event::EventBus;
use reifydb_engine_api::backfill::ScanOrder;
#[cfg(feature = "testing")]
use reifydb_flow::backfill::testing::{InstalledScanHooks, ScanHooks};
use reifydb_flow::{
	backfill::Scan,
	operator::sink::{encode::encode_rows, sink_rows},
};
use reifydb_model::{
	common::{ChangeVersion, CommitVersion},
	interface::{
		catalog::{id::object::TableId, object::ObjectId, view::View},
		change::{Change, ChangeOrigin, Diff},
	},
	key::row::RowKey,
	value::rows::typed_rows,
};
use reifydb_runtime::context::transaction::TransactionContext;
#[cfg(feature = "testing")]
use reifydb_runtime::sync::mutex::Mutex;
use reifydb_testing::{
	engine::{TestAdminTransaction, create_test_admin_transaction},
	flow::rows::row_values,
};
use reifydb_transaction_api::{
	dictionary::DictionaryAllocatorRegistry,
	interceptor::interceptors::Interceptors,
	multi::transaction::MultiTransaction,
	single::SingleTransaction,
	transaction::{Transaction, admin::AdminTransaction, command::CommandTransaction, query::QueryTransaction},
};
use reifydb_value::{
	error::{Diagnostic, ValueError},
	params::Params,
	value::{
		Value,
		datetime::DateTime,
		dictionary::{DictionaryEntryId, DictionaryId},
		row_number::RowNumber,
		system_columns::SystemColumn,
		value_type::{ValueType, field::FieldType},
	},
};

use crate::{
	backfill::{TransactionScan, run},
	vm::executor::Executor,
};

const DROPPED: [&str; 2] = ["#commit_version", "#partition"];

#[cfg(feature = "testing")]
const CONCURRENT: &[&str] = &[
	"INSERT ns::t [{ id: 7, v: 70 }, { id: 8, v: 80 }]",
	"UPDATE ns::t { v: 11 } FILTER { id == 1 }",
	"UPDATE ns::t { v: 61 } FILTER { id == 6 }",
	"DELETE ns::t FILTER { id == 3 or id == 4 }",
];

#[derive(Clone, Copy)]
enum Kind {
	Table,
	View,
	RingBuffer,
	Series,
	Queue,
	Dictionary,
}

#[derive(Clone)]
struct Db {
	executor: Executor,
	multi: MultiTransaction,
	single: SingleTransaction,
	event_bus: EventBus,
	allocators: DictionaryAllocatorRegistry,
	_seed: Arc<TestAdminTransaction>,
}

impl Db {
	fn new() -> Self {
		// Every txn of a test must share one store; the seed txn only lends its store handles.
		let mut seed = create_test_admin_transaction();
		let (multi, single, event_bus) = (seed.multi.clone(), seed.single.clone(), seed.event_bus.clone());
		let allocators = seed.dictionary_allocators().unwrap();
		seed.rollback().unwrap();
		Self {
			executor: Executor::testing(),
			multi,
			single,
			event_bus,
			allocators,
			_seed: Arc::new(seed),
		}
	}

	fn interceptors(&self) -> Interceptors {
		// Without the cache fill, later txns never see committed DDL and transactional views stop updating.
		let mut interceptors = Interceptors::new();
		interceptors.pre_publish.add(Arc::new(CatalogCacheInterceptor::new(&self.executor.catalog)));
		interceptors
	}

	fn admin(&self) -> AdminTransaction {
		let mut txn = AdminTransaction::new(
			self.multi.begin_command(self.multi.generate_transaction_id()).unwrap(),
			self.single.clone(),
			self.event_bus.clone(),
			self.interceptors(),
			Arc::new(TransactionContext::system(self.executor.runtime_context.clone())),
		);
		txn.set_dictionary_allocators(self.allocators.clone());
		txn
	}

	fn command(&self) -> CommandTransaction {
		CommandTransaction::new(
			self.multi.begin_command(self.multi.generate_transaction_id()).unwrap(),
			self.single.clone(),
			self.event_bus.clone(),
			self.interceptors(),
			Arc::new(TransactionContext::system(self.executor.runtime_context.clone())),
		)
	}

	fn query(&self) -> QueryTransaction {
		QueryTransaction::new(
			self.multi.begin_query(self.multi.generate_transaction_id()).unwrap(),
			self.single.clone(),
			Arc::new(TransactionContext::system(self.executor.runtime_context.clone())),
		)
	}

	fn exec(&self, txn: &mut AdminTransaction, rql: &str) {
		let r = self.executor.rql(&mut Transaction::Admin(txn), rql, Params::default());
		if let Some(e) = r.error {
			panic!("{rql}: {e:?}");
		}
	}

	fn exec_command(&self, txn: &mut CommandTransaction, rql: &str) {
		let r = self.executor.rql(&mut Transaction::Command(txn), rql, Params::default());
		if let Some(e) = r.error {
			panic!("{rql}: {e:?}");
		}
	}

	fn commit(&self, statements: &[&str]) -> CommitVersion {
		let mut txn = self.admin();
		for rql in statements {
			self.exec(&mut txn, rql);
		}
		txn.commit().unwrap()
	}

	fn from(&self, tx: &mut Transaction<'_>, source: &str) -> Vec<ResultSet> {
		let rql = format!("FROM {source}");
		let r = self.executor.rql(tx, &rql, Params::default());
		if let Some(e) = r.error {
			panic!("{rql}: {e:?}");
		}
		r.result_sets.into_iter().map(normalized).collect()
	}

	fn id(&self, tx: &mut Transaction<'_>, kind: Kind, name: &str) -> ObjectId {
		let catalog = &self.executor.catalog;
		let ns = catalog.find_namespace_by_name(tx, "ns").unwrap().unwrap().id();
		match kind {
			Kind::Table => ObjectId::table(catalog.find_table_by_name(tx, ns, name).unwrap().unwrap().id),
			Kind::View => ObjectId::view(catalog.find_view_by_name(tx, ns, name).unwrap().unwrap().id()),
			Kind::RingBuffer => {
				ObjectId::ringbuffer(catalog.find_ringbuffer_by_name(tx, ns, name).unwrap().unwrap().id)
			}
			Kind::Series => {
				ObjectId::series(catalog.find_series_by_name(tx, ns, name).unwrap().unwrap().id)
			}
			Kind::Queue => ObjectId::queue(catalog.find_queue_by_name(tx, ns, name).unwrap().unwrap().id),
			Kind::Dictionary => {
				ObjectId::dictionary(catalog.find_dictionary_by_name(tx, ns, name).unwrap().unwrap().id)
			}
		}
	}

	fn view_def(&self, tx: &mut Transaction<'_>, name: &str) -> View {
		let catalog = &self.executor.catalog;
		let ns = catalog.find_namespace_by_name(tx, "ns").unwrap().unwrap().id();
		catalog.find_view_by_name(tx, ns, name).unwrap().unwrap()
	}

	fn mirror(&self, source: &str, view: &str) -> CommitVersion {
		// The deferred flow actor never runs in-crate, so the view must get the source's rows verbatim here.
		let mut txn = self.admin();
		let def = self.view_def(&mut Transaction::Admin(&mut txn), view);
		let storage = def.storage_id();
		let shape = self.executor.catalog.find_view_shape(&mut Transaction::Admin(&mut txn), &def).unwrap();
		let current = self.from(&mut Transaction::Admin(&mut txn), &format!("ns::{source}"));
		let stale = self.from(&mut Transaction::Admin(&mut txn), &format!("ns::{view}"));
		let mut kept = BTreeSet::new();
		for batch in &current {
			let sink = sink_rows(
				&mut None,
				&format!("ns::{view}"),
				&batch.layout,
				&batch.rows,
				def.columns(),
				&self.executor.services().runtime_context,
			)
			.unwrap();
			let encoded = encode_rows(&shape, def.columns(), &sink).unwrap();
			for (number, bytes) in row_numbers(batch).into_iter().zip(encoded) {
				txn.set(vec![(RowKey::new(storage, number).into(), bytes)]).unwrap();
				kept.insert(number);
			}
		}
		for batch in &stale {
			for number in row_numbers(batch) {
				if !kept.contains(&number) {
					txn.remove(vec![(RowKey::new(storage, number).into(), None)]).unwrap();
				}
			}
		}
		txn.commit().unwrap()
	}

	fn backfill(
		&self,
		tx: Transaction<'_>,
		sources: &[ObjectId],
		batch_size: u64,
	) -> (Result<(), ValueError>, Vec<Chunk>) {
		let mut changes = Vec::new();
		let result = run(self.executor.services(), tx, &set(sources), size(batch_size), |_, change, layout| {
			changes.push(chunk(change, layout));
			Ok(())
		});
		(result, changes)
	}

	fn snapshot(&self, tx: Transaction<'_>, sources: &[ObjectId], batch_size: u64) -> (CommitVersion, Vec<Chunk>) {
		let version = tx.version();
		let (result, changes) = self.backfill(tx, sources, batch_size);
		result.unwrap();
		(version, changes)
	}

	fn raw_scan<'a>(&self, tx: Transaction<'a>) -> TransactionScan<'a> {
		TransactionScan {
			services: self.executor.services().clone(),
			tx,
			opened: None,
			order: ScanOrder::OldestFirst,
		}
	}
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Row {
	number: RowNumber,
	values: Vec<Value>,
	time: Option<DateTime>,
}

fn size(rows: u64) -> NonZeroU64 {
	NonZeroU64::new(rows).unwrap()
}

fn set(sources: &[ObjectId]) -> BTreeSet<ObjectId> {
	sources.iter().copied().collect()
}

fn text(value: &str) -> Value {
	Value::Utf8(value.to_string())
}

fn pairs(rows: &[(i32, i32)]) -> Vec<Vec<Value>> {
	rows.iter().map(|&(a, b)| vec![Value::Int32(a), Value::Int32(b)]).collect()
}

fn normalized(result_set: ResultSet) -> ResultSet {
	ResultSet {
		layout: Arc::new(rows_layout(&result_set.layout, &result_set.rows).unwrap()),
		..result_set
	}
}

fn names(batch: &ResultSet) -> Vec<String> {
	batch.layout.columns().iter().map(|column| column.name.clone()).collect()
}

fn without(batch: &ResultSet, dropped: &[&str]) -> ResultSet {
	let kept = batch
		.layout
		.columns()
		.iter()
		.filter(|column| !dropped.contains(&column.name.as_str()))
		.cloned()
		.collect();
	ResultSet {
		layout: Arc::new(RowLayout::new(kept)),
		rows: batch.rows.clone(),
		op: batch.op,
	}
}

fn rows_of(batch: &ResultSet) -> Vec<Row> {
	if batch.rows.is_empty() {
		return Vec::new();
	}
	let (layout, rows) = (&batch.layout, &batch.rows);
	let times = layout.position(SystemColumn::Time.name()).map(|_| {
		row_values(layout, rows, SystemColumn::Time.name())
			.into_iter()
			.map(|value| match value {
				Value::None {
					..
				} => None,
				value => Some(datetime(value)),
			})
			.collect::<Vec<_>>()
	});
	let slot = |system: SystemColumn| {
		layout.columns()
			.iter()
			.find(|column| column.name == system.name())
			.unwrap_or_else(|| panic!("the batch has no {} column", system.name()))
			.slot
	};
	let number = slot(SystemColumn::RowNumbers);
	rows.iter()
		.enumerate()
		.map(|(index, row)| Row {
			number: row_number(row.value(number)),
			values: layout.user_columns().map(|column| row.value(column.slot)).collect(),
			time: times.as_ref().and_then(|times| times[index]),
		})
		.collect()
}

fn row_number(value: Value) -> RowNumber {
	match value {
		Value::Uint64(n) => RowNumber(n),
		other => panic!("a row number must be a uint64, got {other:?}"),
	}
}

fn datetime(value: Value) -> DateTime {
	match value {
		Value::DateTime(at) => at,
		other => panic!("a stamp must be a datetime, got {other:?}"),
	}
}

fn row_times(batch: &ResultSet) -> Vec<DateTime> {
	row_values(&batch.layout, &batch.rows, SystemColumn::Time.name()).into_iter().map(datetime).collect()
}

fn row_numbers(batch: &ResultSet) -> Vec<RowNumber> {
	row_values(&batch.layout, &batch.rows, SystemColumn::RowNumbers.name()).into_iter().map(row_number).collect()
}

#[derive(Debug, Clone)]
struct Chunk {
	change: Change,
	post: ResultSet,
}

impl Deref for Chunk {
	type Target = Change;

	fn deref(&self) -> &Change {
		&self.change
	}
}

fn chunk(change: Change, layout: &RowLayout) -> Chunk {
	let post = match change.diffs.first() {
		Some(Diff::Insert {
			post,
			..
		}) => post.to_vec(),
		_ => Vec::new(),
	};
	let post = normalized(ResultSet {
		layout: Arc::new(layout.clone()),
		rows: Rows::new(post),
		op: None,
	});
	Chunk {
		change,
		post,
	}
}

fn post(change: &Chunk) -> &ResultSet {
	assert_eq!(change.diffs.len(), 1, "a snapshot chunk must be exactly one diff");
	match &change.diffs[0] {
		Diff::Insert {
			..
		} => &change.post,
		other => panic!("a snapshot chunk must be an insert, got {other:?}"),
	}
}

fn chunk_sizes(changes: &[Chunk]) -> Vec<usize> {
	changes.iter().map(|change| post(change).rows.len()).collect()
}

fn snapshot_rows(changes: &[Chunk]) -> Vec<Row> {
	let mut rows: Vec<Row> = changes.iter().flat_map(|change| rows_of(post(change))).collect();
	rows.sort();
	rows
}

fn user_values(changes: &[Chunk]) -> Vec<Vec<Value>> {
	let mut values: Vec<Vec<Value>> = snapshot_rows(changes).into_iter().map(|row| row.values).collect();
	values.sort();
	values
}

fn from_rows(from: &[ResultSet], dropped: &[&str]) -> (Vec<String>, Vec<Row>) {
	let projected: Vec<ResultSet> = from.iter().map(|batch| without(batch, dropped)).collect();
	let names = names(&projected[0]);
	let mut rows: Vec<Row> = projected.iter().flat_map(rows_of).collect();
	rows.sort();
	(names, rows)
}

fn from_user_values(from: &[ResultSet]) -> Vec<Vec<Value>> {
	let (_, rows) = from_rows(from, &DROPPED);
	let mut values: Vec<Vec<Value>> = rows.into_iter().map(|row| row.values).collect();
	values.sort();
	values
}

fn assert_matches_from(
	changes: &[Chunk],
	source: ObjectId,
	version: CommitVersion,
	from: &[ResultSet],
	dropped: &[&str],
) -> Vec<Row> {
	let (expected_names, expected_rows) = from_rows(from, dropped);
	for change in changes {
		assert_eq!(
			change.origin,
			ChangeOrigin::Object(source),
			"every change must come from the scanned source"
		);
		assert_eq!(change.version, ChangeVersion::from(version), "every snapshot change must carry V");
		let post = post(change);
		assert!(!post.rows.is_empty(), "a 0-row chunk must never reach consume");
		let commit_version = SystemColumn::CommitVersion.name();
		if post.layout.position(commit_version).is_some() {
			for stamp in row_values(&post.layout, &post.rows, commit_version) {
				assert!(
					matches!(stamp, Value::None { .. }),
					"B2b: a snapshot chunk must leave the commit version for the source to stamp, got {stamp:?}"
				);
			}
		}
		let time = SystemColumn::Time.name();
		let hidden_time = !expected_names.iter().any(|name| name == time);
		let columns: Vec<String> = names(post)
			.into_iter()
			.filter(|name| name != commit_version && !(hidden_time && name == time))
			.collect();
		assert!(
			!columns.iter().any(|name| name == "#partition"),
			"B2b: snapshot rows must not carry #partition, got {columns:?}"
		);
		assert_eq!(
			columns, expected_names,
			"a snapshot chunk must carry the same columns as `from`, minus {dropped:?}"
		);
		for time in row_times(post) {
			assert_eq!(
				change.changed_at, time,
				"a snapshot change must be one #time run stamped with that #time"
			);
		}
	}
	let rows = snapshot_rows(changes);
	let numbers: BTreeSet<RowNumber> = rows.iter().map(|row| row.number).collect();
	assert_eq!(numbers.len(), rows.len(), "a row must never be delivered twice");
	assert_eq!(rows, expected_rows, "the backfill at V must equal `from` at V, stamps included");
	rows
}

fn table_with_history(db: &Db) {
	db.commit(&[
		"CREATE NAMESPACE ns",
		"CREATE TABLE ns::t { id: int32, v: int32 }",
		"INSERT ns::t [{ id: 1, v: 10 }, { id: 2, v: 20 }, { id: 3, v: 30 }, { id: 4, v: 40 }, { id: 5, v: 50 }, { id: 6, v: 60 }]",
	]);
	db.commit(&["UPDATE ns::t { v: 21 } FILTER { id == 2 }", "DELETE ns::t FILTER { id == 3 }"]);
	db.commit(&[
		"INSERT ns::t [{ id: 7, v: 70 }]",
		"UPDATE ns::t { v: 51 } FILTER { id == 5 }",
		"DELETE ns::t FILTER { id == 6 }",
	]);
	db.commit(&["INSERT ns::t [{ id: 8, v: 80 }]"]);
}

fn six_rows(db: &Db) -> CommitVersion {
	db.commit(&[
		"CREATE NAMESPACE ns",
		"CREATE TABLE ns::t { id: int32, v: int32 }",
		"INSERT ns::t [{ id: 1, v: 10 }, { id: 2, v: 20 }, { id: 3, v: 30 }, { id: 4, v: 40 }, { id: 5, v: 50 }, { id: 6, v: 60 }]",
	])
}

fn error(code: &str) -> ValueError {
	ValueError(Box::new(Diagnostic {
		code: code.to_string(),
		..Default::default()
	}))
}

#[test]
fn a_table_backfill_at_v_equals_from_at_v_after_inserts_updates_and_deletes() {
	// A scan that reads latest, keeps #commit_version, or re-stamps rows would diverge from `from` at the same V.
	let db = Db::new();
	table_with_history(&db);
	let mut q = db.query();
	let t = db.id(&mut Transaction::Query(&mut q), Kind::Table, "t");
	let (v, changes) = db.snapshot(Transaction::Query(&mut q), &[t], 2);
	let from = db.from(&mut Transaction::Query(&mut q), "ns::t");
	let rows = assert_matches_from(&changes, t, v, &from, &DROPPED);
	assert_eq!(user_values(&changes), pairs(&[(1, 10), (2, 21), (4, 40), (5, 51), (7, 70), (8, 80)]));
	let time_of = |id: i32| rows.iter().find(|row| row.values[0] == Value::Int32(id)).unwrap().time;
	assert_eq!(time_of(4), time_of(1), "a row never updated must keep its insert #time");
	assert!(time_of(2) > time_of(1), "an updated row must carry its update #time");
	assert!(time_of(5) > time_of(2), "a row updated in a later commit must carry the later update #time");
	assert!(time_of(7) > time_of(1), "the later insert must carry a later #time, else no batch mixes two runs");
	let sizes = chunk_sizes(&changes);
	assert!(sizes.iter().all(|&rows| rows <= 2), "a run must stay within its batch of 2, got {sizes:?}");
	assert!(
		changes.len() > 3,
		"some batch of 2 must hold two #time runs, else the run cut proves nothing, got {sizes:?}"
	);
}

#[test]
fn a_table_with_a_time_source_carries_time_from_the_stored_row() {
	// #time must come from the stored row (event column or last write), never from the scan clock.
	let db = Db::new();
	db.commit(&[
		"CREATE NAMESPACE ns",
		"CREATE TABLE ns::e { id: int32, at: datetime, n: int32 } WITH { time: event(at) }",
		"CREATE TABLE ns::p { id: int32, n: int32 } WITH { time: processing }",
		"INSERT ns::e [{ id: 1, at: cast('2024-01-01T00:00:00Z', datetime), n: 1 }, { id: 2, at: cast('2024-02-01T00:00:00Z', datetime), n: 2 }, { id: 3, at: cast('2024-03-01T00:00:00Z', datetime), n: 3 }]",
		"INSERT ns::p [{ id: 1, n: 1 }, { id: 2, n: 2 }, { id: 3, n: 3 }]",
	]);
	db.commit(&["UPDATE ns::e { n: 20 } FILTER { id == 2 }", "UPDATE ns::p { n: 20 } FILTER { id == 2 }"]);
	let mut q = db.query();
	let e = db.id(&mut Transaction::Query(&mut q), Kind::Table, "e");
	let p = db.id(&mut Transaction::Query(&mut q), Kind::Table, "p");
	let (v, changes) = db.snapshot(Transaction::Query(&mut q), &[e, p], 2);
	let of = |source: ObjectId| -> Vec<Chunk> {
		changes.iter().filter(|change| change.origin == ChangeOrigin::Object(source)).cloned().collect()
	};
	let from_e = db.from(&mut Transaction::Query(&mut q), "ns::e");
	let from_p = db.from(&mut Transaction::Query(&mut q), "ns::p");
	let event_rows = assert_matches_from(&of(e), e, v, &from_e, &DROPPED);
	let processing_rows = assert_matches_from(&of(p), p, v, &from_p, &DROPPED);
	assert_eq!(event_rows.len(), 3);
	for row in &event_rows {
		let Value::DateTime(at) = row.values[1] else {
			panic!("column at must be a datetime, got {:?}", row.values[1]);
		};
		assert_eq!(row.time, Some(at), "event time #time must equal the at column");
	}
	assert_eq!(processing_rows.len(), 3);
	let time_of = |id: i32| processing_rows.iter().find(|row| row.values[0] == Value::Int32(id)).unwrap().time;
	assert!(time_of(1).is_some(), "a processing time row must carry #time");
	assert_eq!(time_of(3), time_of(1), "a processing row never updated must keep its insert #time");
	assert!(time_of(2) > time_of(1), "a processing time update must carry the update #time");
}

#[test]
fn a_transactional_view_backfill_equals_from_the_view() {
	// The view scan node must read the view's own stored rows at V, not its sources.
	let db = Db::new();
	db.commit(&[
		"CREATE NAMESPACE ns",
		"CREATE TABLE ns::t { id: int32, v: int32 }",
		"CREATE TRANSACTIONAL VIEW ns::v { id: int32, v: int32 } AS { FROM ns::t FILTER { v > 15 } }",
		"INSERT ns::t [{ id: 1, v: 10 }, { id: 2, v: 20 }, { id: 3, v: 30 }, { id: 4, v: 40 }]",
	]);
	db.commit(&["UPDATE ns::t { v: 31 } FILTER { id == 3 }", "DELETE ns::t FILTER { id == 4 }"]);
	db.commit(&["INSERT ns::t [{ id: 5, v: 50 }, { id: 6, v: 5 }]"]);
	let mut q = db.query();
	let view = db.id(&mut Transaction::Query(&mut q), Kind::View, "v");
	let (v, changes) = db.snapshot(Transaction::Query(&mut q), &[view], 2);
	let from = db.from(&mut Transaction::Query(&mut q), "ns::v");
	assert_matches_from(&changes, view, v, &from, &DROPPED);
	assert_eq!(user_values(&changes), pairs(&[(2, 20), (3, 31), (5, 50)]));
}

#[test]
fn a_deferred_view_backfill_equals_from_the_view() {
	// A deferred view is read from its stored rows like any view; without guard handling its scan would not open.
	let db = Db::new();
	db.commit(&[
		"CREATE NAMESPACE ns",
		"CREATE TABLE ns::t { id: int32, v: int32 }",
		"CREATE DEFERRED VIEW ns::dv { id: int32, v: int32 } AS { FROM ns::t }",
		"INSERT ns::t [{ id: 1, v: 10 }, { id: 2, v: 20 }, { id: 3, v: 30 }, { id: 4, v: 40 }]",
	]);
	db.mirror("t", "dv");
	db.commit(&["UPDATE ns::t { v: 21 } FILTER { id == 2 }", "DELETE ns::t FILTER { id == 3 }"]);
	db.mirror("t", "dv");
	db.commit(&["INSERT ns::t [{ id: 5, v: 50 }]"]);
	db.mirror("t", "dv");
	for scan_in_admin in [false, true] {
		let (dv, v, changes, from) = if scan_in_admin {
			let mut txn = db.admin();
			let dv = db.id(&mut Transaction::Admin(&mut txn), Kind::View, "dv");
			let (v, changes) = db.snapshot(Transaction::Admin(&mut txn), &[dv], 2);
			let from = db.from(&mut Transaction::Admin(&mut txn), "ns::dv");
			txn.rollback().unwrap();
			(dv, v, changes, from)
		} else {
			let mut q = db.query();
			let dv = db.id(&mut Transaction::Query(&mut q), Kind::View, "dv");
			let (v, changes) = db.snapshot(Transaction::Query(&mut q), &[dv], 2);
			let from = db.from(&mut Transaction::Query(&mut q), "ns::dv");
			(dv, v, changes, from)
		};
		assert_matches_from(&changes, dv, v, &from, &DROPPED);
		assert_eq!(user_values(&changes), pairs(&[(1, 10), (2, 21), (4, 40), (5, 50)]));
	}
}

#[test]
fn a_ringbuffer_backfill_equals_from_after_eviction_updates_and_deletes() {
	// An insert must fill a freed slot before evicting the oldest live row; a scan from the wrong slot drops or
	// repeats rows.
	let db = Db::new();
	db.commit(&[
		"CREATE NAMESPACE ns",
		"CREATE RINGBUFFER ns::rb { a: int32, b: int32 } WITH { capacity: 5 }",
		"INSERT ns::rb [{ a: 1, b: 10 }, { a: 2, b: 20 }, { a: 3, b: 30 }]",
	]);
	db.commit(&["UPDATE ns::rb { b: 21 } FILTER { a == 2 }", "DELETE ns::rb FILTER { a == 3 }"]);
	db.commit(&["INSERT ns::rb [{ a: 4, b: 40 }, { a: 5, b: 50 }, { a: 6, b: 60 }, { a: 7, b: 70 }]"]);
	let mut q = db.query();
	let rb = db.id(&mut Transaction::Query(&mut q), Kind::RingBuffer, "rb");
	let (v, changes) = db.snapshot(Transaction::Query(&mut q), &[rb], 2);
	let from = db.from(&mut Transaction::Query(&mut q), "ns::rb");
	assert_matches_from(&changes, rb, v, &from, &DROPPED);
	assert_eq!(user_values(&changes), pairs(&[(2, 21), (4, 40), (5, 50), (6, 60), (7, 70)]));
	assert_eq!(chunk_sizes(&changes), vec![1, 1, 2, 1]);
}

#[test]
fn a_series_backfill_equals_from_after_updates_and_deletes() {
	// The series scan fills its own stamps; they must match what `from` shows at V.
	let db = Db::new();
	db.commit(&[
		"CREATE NAMESPACE ns",
		"CREATE SERIES ns::s { ts: int64, val: int32 } WITH { key: ts }",
		"INSERT ns::s [{ ts: 1, val: 1 }, { ts: 2, val: 2 }, { ts: 3, val: 3 }, { ts: 4, val: 4 }]",
	]);
	db.commit(&["UPDATE ns::s { val: 20 } FILTER { ts == 2 }", "DELETE ns::s FILTER { ts == 3 }"]);
	db.commit(&["INSERT ns::s [{ ts: 5, val: 5 }]"]);
	let mut q = db.query();
	let s = db.id(&mut Transaction::Query(&mut q), Kind::Series, "s");
	let (v, changes) = db.snapshot(Transaction::Query(&mut q), &[s], 2);
	let from = db.from(&mut Transaction::Query(&mut q), "ns::s");
	assert_matches_from(&changes, s, v, &from, &DROPPED);
	let expected: Vec<Vec<Value>> = [(1, 1), (2, 20), (4, 4), (5, 5)]
		.iter()
		.map(|&(ts, val)| vec![Value::Int64(ts), Value::Int32(val)])
		.collect();
	assert_eq!(user_values(&changes), expected);
}

#[test]
fn a_tagged_series_backfill_keeps_the_tag_column_that_live_changes_carry() {
	// Without the tag in the first load, a flow that filters by it never sees the rows stored before it.
	let db = Db::new();
	db.commit(&[
		"CREATE NAMESPACE ns",
		"CREATE ENUM ns::status { Active, Inactive }",
		"CREATE SERIES ns::m { ts: datetime, val: int32 } WITH { key: ts, tag: ns::status }",
		"INSERT ns::m [{ ts: cast('2024-01-01T00:00:00Z', datetime), val: 1, tag: 0 }, { ts: cast('2024-01-02T00:00:00Z', datetime), val: 2, tag: 1 }, { ts: cast('2024-01-03T00:00:00Z', datetime), val: 3, tag: 1 }]",
	]);
	db.commit(&["DELETE ns::m FILTER { val == 3 }"]);
	let mut q = db.query();
	let m = db.id(&mut Transaction::Query(&mut q), Kind::Series, "m");
	let (_, changes) = db.snapshot(Transaction::Query(&mut q), &[m], 1);
	assert_eq!(names(post(&changes[0]))[..3], ["ts", "tag", "val"], "the tag must follow the key");
	let tags_and_values: Vec<Vec<Value>> = user_values(&changes).into_iter().map(|row| row[1..].to_vec()).collect();
	assert_eq!(
		tags_and_values,
		[[Value::Uint8(0), Value::Int32(1)], [Value::Uint8(1), Value::Int32(2)]],
		"a live change carries the number of the tag, so the first load must too"
	);
	assert_eq!(chunk_sizes(&changes), vec![1, 1]);
}

#[test]
fn a_partitioned_table_backfill_equals_from_without_the_partition_column() {
	// Partitioned rows live under per-partition keys; the scan must walk every partition once and drop #partition.
	let db = Db::new();
	db.commit(&[
		"CREATE NAMESPACE ns",
		"CREATE TABLE ns::p { id: int32, region: utf8, n: int32 } WITH { partition: { by: { region } } }",
		"INSERT ns::p [{ id: 1, region: 'eu', n: 1 }, { id: 2, region: 'us', n: 2 }, { id: 3, region: 'eu', n: 3 }, { id: 4, region: 'ap', n: 4 }, { id: 5, region: 'us', n: 5 }, { id: 6, region: 'ap', n: 6 }]",
	]);
	db.commit(&["UPDATE ns::p { n: 30 } FILTER { id == 3 }", "DELETE ns::p FILTER { id == 5 }"]);
	db.commit(&["INSERT ns::p [{ id: 7, region: 'sa', n: 7 }]"]);
	let mut q = db.query();
	let p = db.id(&mut Transaction::Query(&mut q), Kind::Table, "p");
	for batch_size in [1, 2, 4, 100] {
		let (v, changes) = db.snapshot(Transaction::Query(&mut q), &[p], batch_size);
		let from = db.from(&mut Transaction::Query(&mut q), "ns::p");
		assert!(
			names(&from[0]).contains(&"#partition".to_string()),
			"the fixture relies on `from` showing #partition"
		);
		assert_matches_from(&changes, p, v, &from, &DROPPED);
		assert!(
			chunk_sizes(&changes).iter().all(|&rows| rows as u64 <= batch_size),
			"every chunk must stay within batch_size {batch_size}, got {:?}",
			chunk_sizes(&changes)
		);
		let ids: Vec<Value> = user_values(&changes).into_iter().map(|row| row[0].clone()).collect();
		assert_eq!(ids, [1, 2, 3, 4, 6, 7].map(Value::Int32).to_vec());
	}
}

#[test]
fn a_partitioned_ringbuffer_backfill_equals_from_without_the_partition_column() {
	// Each partition of a ring buffer has its own slot range; a scan of one partition only would drop rows.
	let db = Db::new();
	db.commit(&[
		"CREATE NAMESPACE ns",
		"CREATE RINGBUFFER ns::rb { region: utf8, n: int32 } WITH { capacity: 10, partition: { by: { region } } }",
		"INSERT ns::rb [{ region: 'eu', n: 1 }, { region: 'us', n: 2 }, { region: 'eu', n: 3 }, { region: 'ap', n: 4 }]",
	]);
	db.commit(&["DELETE ns::rb FILTER { n == 3 }", "INSERT ns::rb [{ region: 'us', n: 5 }]"]);
	let mut q = db.query();
	let rb = db.id(&mut Transaction::Query(&mut q), Kind::RingBuffer, "rb");
	for batch_size in [1, 3, 100] {
		let (v, changes) = db.snapshot(Transaction::Query(&mut q), &[rb], batch_size);
		let from = db.from(&mut Transaction::Query(&mut q), "ns::rb");
		assert_matches_from(&changes, rb, v, &from, &DROPPED);
		assert!(chunk_sizes(&changes).iter().all(|&rows| rows as u64 <= batch_size));
		let ns: Vec<Value> = user_values(&changes).into_iter().map(|row| row[1].clone()).collect();
		let mut ns = ns;
		ns.sort();
		assert_eq!(ns, [1, 2, 4, 5].map(Value::Int32).to_vec());
	}
}

#[test]
fn a_partitioned_event_time_ringbuffer_backfills_in_insert_order_not_in_time_order() {
	// The merge across partitions must order on the insert sequence; ordering on event #time breaks the heap
	// precondition.
	let db = Db::new();
	db.commit(&[
		"CREATE NAMESPACE ns",
		"CREATE RINGBUFFER ns::rb { region: utf8, at: datetime, n: int32 } WITH { capacity: 10, time: event(at), partition: { by: { region } } }",
	]);
	db.commit(&["INSERT ns::rb [{ region: 'eu', at: cast('2024-03-01T00:00:00Z', datetime), n: 1 }]"]);
	db.commit(&["INSERT ns::rb [{ region: 'us', at: cast('2024-01-01T00:00:00Z', datetime), n: 2 }]"]);
	db.commit(&["INSERT ns::rb [{ region: 'eu', at: cast('2024-02-01T00:00:00Z', datetime), n: 3 }]"]);
	let mut q = db.query();
	let rb = db.id(&mut Transaction::Query(&mut q), Kind::RingBuffer, "rb");
	for batch_size in [1, 2, 100] {
		let (_, changes) = db.snapshot(Transaction::Query(&mut q), &[rb], batch_size);
		let ns: Vec<Value> = changes
			.iter()
			.flat_map(|change| rows_of(post(change)))
			.map(|row| row.values[2].clone())
			.collect();
		assert_eq!(
			ns,
			[1, 2, 3].map(Value::Int32).to_vec(),
			"batch size {batch_size}: time order would give 2,3,1 and partition order 1,3,2"
		);
	}
}

#[test]
fn several_sources_are_scanned_one_after_another_in_object_id_order_at_one_version() {
	// every source of one backfill is read at the same V; interleaved sources would break per-source chunking.
	let db = Db::new();
	db.commit(&[
		"CREATE NAMESPACE ns",
		"CREATE TABLE ns::t { id: int32, v: int32 }",
		"CREATE TRANSACTIONAL VIEW ns::v { id: int32, v: int32 } AS { FROM ns::t }",
		"CREATE RINGBUFFER ns::rb { a: int32 } WITH { capacity: 10 }",
		"CREATE SERIES ns::s { ts: int64, val: int32 } WITH { key: ts }",
		"INSERT ns::t [{ id: 1, v: 10 }, { id: 2, v: 20 }, { id: 3, v: 30 }]",
		"INSERT ns::rb [{ a: 1 }, { a: 2 }, { a: 3 }]",
		"INSERT ns::s [{ ts: 1, val: 1 }, { ts: 2, val: 2 }, { ts: 3, val: 3 }]",
	]);
	let mut q = db.query();
	let t = db.id(&mut Transaction::Query(&mut q), Kind::Table, "t");
	let view = db.id(&mut Transaction::Query(&mut q), Kind::View, "v");
	let rb = db.id(&mut Transaction::Query(&mut q), Kind::RingBuffer, "rb");
	let s = db.id(&mut Transaction::Query(&mut q), Kind::Series, "s");
	let (v, changes) = db.snapshot(Transaction::Query(&mut q), &[s, rb, view, t], 2);
	let origins: Vec<ObjectId> = changes
		.iter()
		.map(|change| match change.origin {
			ChangeOrigin::Object(source) => source,
			ref other => panic!("a snapshot change must come from a source object, got {other:?}"),
		})
		.collect();
	let mut expected = origins.clone();
	expected.sort();
	assert_eq!(origins, expected, "sources must be scanned in ObjectId order, one after another");
	let mut distinct = origins.clone();
	distinct.dedup();
	assert_eq!(distinct, vec![t, view, rb, s], "every non-empty source must be scanned exactly once");
	for (source, name) in [(t, "ns::t"), (view, "ns::v"), (rb, "ns::rb"), (s, "ns::s")] {
		let own: Vec<Chunk> = changes
			.iter()
			.filter(|change| change.origin == ChangeOrigin::Object(source))
			.cloned()
			.collect();
		let from = db.from(&mut Transaction::Query(&mut q), name);
		assert_matches_from(&own, source, v, &from, &DROPPED);
	}
}

#[test]
fn a_commit_after_the_query_txn_began_is_invisible_to_its_backfill() {
	// The scan must read at the txn's own snapshot; reading latest would show the later insert, update and delete.
	let db = Db::new();
	db.commit(&[
		"CREATE NAMESPACE ns",
		"CREATE TABLE ns::t { id: int32, v: int32 }",
		"INSERT ns::t [{ id: 1, v: 10 }, { id: 2, v: 20 }, { id: 3, v: 30 }]",
	]);
	let mut q = db.query();
	let t = db.id(&mut Transaction::Query(&mut q), Kind::Table, "t");
	let later = db.commit(&[
		"INSERT ns::t [{ id: 4, v: 40 }]",
		"UPDATE ns::t { v: 11 } FILTER { id == 1 }",
		"DELETE ns::t FILTER { id == 2 }",
	]);
	let (v, changes) = db.snapshot(Transaction::Query(&mut q), &[t], 2);
	assert!(later > v, "the concurrent commit must land after V, got V {v:?} and commit {later:?}");
	assert_eq!(user_values(&changes), pairs(&[(1, 10), (2, 20), (3, 30)]));
	let mut fresh = db.query();
	assert_eq!(
		from_user_values(&db.from(&mut Transaction::Query(&mut fresh), "ns::t")),
		pairs(&[(1, 11), (3, 30), (4, 40)]),
		"the concurrent commit must really have landed"
	);
}

#[test]
fn an_admin_txn_backfill_sees_its_own_writes_and_not_a_commit_made_after_it_began() {
	// A scan inside a write txn must show its own pending rows and never a concurrent commit.
	let db = Db::new();
	db.commit(&[
		"CREATE NAMESPACE ns",
		"CREATE TABLE ns::t { id: int32, v: int32 }",
		"INSERT ns::t [{ id: 1, v: 10 }, { id: 2, v: 20 }, { id: 3, v: 30 }]",
	]);
	let mut txn = db.admin();
	db.exec(&mut txn, "INSERT ns::t [{ id: 10, v: 100 }]");
	db.exec(&mut txn, "UPDATE ns::t { v: 31 } FILTER { id == 3 }");
	let t = db.id(&mut Transaction::Admin(&mut txn), Kind::Table, "t");
	let later = db.commit(&["INSERT ns::t [{ id: 4, v: 40 }]", "DELETE ns::t FILTER { id == 1 }"]);
	let (v, changes) = db.snapshot(Transaction::Admin(&mut txn), &[t], 2);
	assert_eq!(v, txn.version(), "V is the admin txn's read version");
	assert!(later > v);
	assert_eq!(user_values(&changes), pairs(&[(1, 10), (2, 20), (3, 31), (10, 100)]));
	let from = db.from(&mut Transaction::Admin(&mut txn), "ns::t");
	assert_matches_from(&changes, t, v, &from, &DROPPED);
	txn.rollback().unwrap();
}

#[test]
fn a_command_txn_backfill_sees_its_own_uncommitted_inserts_updates_and_deletes() {
	// A backfill before the txn commits must include the txn's own writes in the snapshot.
	let db = Db::new();
	db.commit(&[
		"CREATE NAMESPACE ns",
		"CREATE TABLE ns::t { id: int32, v: int32 }",
		"INSERT ns::t [{ id: 1, v: 10 }, { id: 2, v: 20 }, { id: 3, v: 30 }]",
	]);
	let mut cmd = db.command();
	db.exec_command(&mut cmd, "INSERT ns::t [{ id: 4, v: 40 }]");
	db.exec_command(&mut cmd, "UPDATE ns::t { v: 11 } FILTER { id == 1 }");
	db.exec_command(&mut cmd, "DELETE ns::t FILTER { id == 2 }");
	let t = db.id(&mut Transaction::Command(&mut cmd), Kind::Table, "t");
	let (v, changes) = db.snapshot(Transaction::Command(&mut cmd), &[t], 2);
	assert_eq!(v, cmd.version(), "V is the command txn's read version");
	assert_eq!(user_values(&changes), pairs(&[(1, 11), (3, 30), (4, 40)]));
	let from = db.from(&mut Transaction::Command(&mut cmd), "ns::t");
	assert_matches_from(&changes, t, v, &from, &DROPPED);
	let committed = cmd.commit().unwrap();
	assert!(committed > v, "the read version V must precede the commit version");
}

#[test]
fn an_admin_txn_backfill_sees_a_table_and_view_it_created_and_filled_itself() {
	// A view over rows inserted in the same uncommitted txn must see that txn's table and rows.
	let db = Db::new();
	let mut txn = db.admin();
	db.exec(&mut txn, "CREATE NAMESPACE ns");
	db.exec(&mut txn, "CREATE TABLE ns::t { id: int32, v: int32 }");
	db.exec(&mut txn, "INSERT ns::t [{ id: 1, v: 10 }, { id: 2, v: 20 }, { id: 3, v: 30 }]");
	db.exec(&mut txn, "CREATE TRANSACTIONAL VIEW ns::v { id: int32, v: int32 } AS { FROM ns::t }");
	db.exec(&mut txn, "INSERT ns::t [{ id: 4, v: 40 }]");
	db.exec(&mut txn, "DELETE ns::t FILTER { id == 2 }");
	let t = db.id(&mut Transaction::Admin(&mut txn), Kind::Table, "t");
	let view = db.id(&mut Transaction::Admin(&mut txn), Kind::View, "v");
	let (v, changes) = db.snapshot(Transaction::Admin(&mut txn), &[t, view], 1);
	let of = |source: ObjectId| -> Vec<Chunk> {
		changes.iter().filter(|change| change.origin == ChangeOrigin::Object(source)).cloned().collect()
	};
	assert_eq!(user_values(&of(t)), pairs(&[(1, 10), (3, 30), (4, 40)]));
	let from_t = db.from(&mut Transaction::Admin(&mut txn), "ns::t");
	assert_matches_from(&of(t), t, v, &from_t, &DROPPED);
	let from_v = db.from(&mut Transaction::Admin(&mut txn), "ns::v");
	assert_matches_from(&of(view), view, v, &from_v, &DROPPED);
	assert_eq!(
		user_values(&of(view)),
		pairs(&[(1, 10), (3, 30), (4, 40)]),
		"the view holds the rows at its create plus the later writes"
	);
	txn.rollback().unwrap();
}

#[test]
fn a_transactional_view_written_earlier_in_the_same_txn_is_seen_by_the_backfill() {
	// A view over a transactional view is backfilled in the txn that feeds it; its pending rows must be visible.
	let db = Db::new();
	db.commit(&[
		"CREATE NAMESPACE ns",
		"CREATE TABLE ns::t { id: int32, v: int32 }",
		"CREATE TRANSACTIONAL VIEW ns::v { id: int32, v: int32 } AS { FROM ns::t }",
		"INSERT ns::t [{ id: 1, v: 10 }, { id: 2, v: 20 }]",
	]);
	let mut cmd = db.command();
	db.exec_command(&mut cmd, "INSERT ns::t [{ id: 3, v: 30 }]");
	db.exec_command(&mut cmd, "UPDATE ns::t { v: 11 } FILTER { id == 1 }");
	db.exec_command(&mut cmd, "DELETE ns::t FILTER { id == 2 }");
	let view = db.id(&mut Transaction::Command(&mut cmd), Kind::View, "v");
	let (v, changes) = db.snapshot(Transaction::Command(&mut cmd), &[view], 2);
	assert_eq!(user_values(&changes), pairs(&[(1, 11), (3, 30)]));
	let from = db.from(&mut Transaction::Command(&mut cmd), "ns::v");
	assert_matches_from(&changes, view, v, &from, &DROPPED);
	cmd.rollback().unwrap();
}

#[test]
fn a_deferred_view_whose_upstream_this_txn_wrote_is_an_error_not_stale_rows() {
	// The deferred view cannot hold this txn's upstream writes yet; scanning it anyway would seed a stale snapshot.
	let db = Db::new();
	db.commit(&[
		"CREATE NAMESPACE ns",
		"CREATE TABLE ns::t { id: int32, v: int32 }",
		"CREATE DEFERRED VIEW ns::dv { id: int32, v: int32 } AS { FROM ns::t }",
		"INSERT ns::t [{ id: 1, v: 10 }]",
	]);
	db.mirror("t", "dv");
	let mut txn = db.admin();
	db.exec(&mut txn, "INSERT ns::t [{ id: 2, v: 20 }]");
	let t = db.id(&mut Transaction::Admin(&mut txn), Kind::Table, "t");
	let dv = db.id(&mut Transaction::Admin(&mut txn), Kind::View, "dv");
	let (result, changes) = db.backfill(Transaction::Admin(&mut txn), &[dv], 2);
	let err = result.unwrap_err();
	assert_eq!(err.0.code, "TXN_015", "a stale deferred view read must fail loud, got {err:?}");
	assert!(changes.is_empty(), "no stale view row may reach consume");
	let (_, changes) = db.snapshot(Transaction::Admin(&mut txn), &[t], 2);
	assert_eq!(user_values(&changes), pairs(&[(1, 10), (2, 20)]), "the upstream table itself stays scannable");
	txn.rollback().unwrap();
}

#[test]
fn a_query_txn_at_an_older_leased_version_does_not_see_later_commits() {
	// A scan at a leased V must keep every commit after the lease out of the snapshot.
	let db = Db::new();
	db.commit(&[
		"CREATE NAMESPACE ns",
		"CREATE TABLE ns::t { id: int32, v: int32 }",
		"INSERT ns::t [{ id: 1, v: 10 }, { id: 2, v: 20 }, { id: 3, v: 30 }]",
	]);
	let (leased, lease) = db.multi.acquire_current_snapshot_lease().unwrap();
	let later = db.commit(&[
		"INSERT ns::t [{ id: 4, v: 40 }]",
		"UPDATE ns::t { v: 11 } FILTER { id == 1 }",
		"DELETE ns::t FILTER { id == 2 }",
	]);
	assert!(later > leased);
	let mut old = QueryTransaction::new(
		db.multi.begin_query_at_version(db.multi.generate_transaction_id(), &lease).unwrap(),
		db.single.clone(),
		Arc::new(TransactionContext::system(db.executor.runtime_context.clone())),
	);
	let t = db.id(&mut Transaction::Query(&mut old), Kind::Table, "t");
	let (v, changes) = db.snapshot(Transaction::Query(&mut old), &[t], 2);
	assert_eq!(v, leased, "V must be the leased version");
	assert_eq!(user_values(&changes), pairs(&[(1, 10), (2, 20), (3, 30)]));
	let from = db.from(&mut Transaction::Query(&mut old), "ns::t");
	assert_matches_from(&changes, t, v, &from, &DROPPED);
	drop(lease);
}

#[test]
fn chunks_stay_within_batch_size_and_union_to_the_source_exactly() {
	// A wrong resume key repeats or skips a row at a chunk edge; an ignored batch_size gives one huge chunk.
	let db = Db::new();
	db.commit(&[
		"CREATE NAMESPACE ns",
		"CREATE TABLE ns::t { id: int32, v: int32 }",
		"CREATE TRANSACTIONAL VIEW ns::v { id: int32, v: int32 } AS { FROM ns::t }",
		"CREATE RINGBUFFER ns::rb { a: int32 } WITH { capacity: 10 }",
		"CREATE SERIES ns::s { ts: int64, val: int32 } WITH { key: ts }",
		"INSERT ns::t [{ id: 1, v: 10 }, { id: 2, v: 20 }, { id: 3, v: 30 }, { id: 4, v: 40 }, { id: 5, v: 50 }, { id: 6, v: 60 }]",
		"INSERT ns::rb [{ a: 1 }, { a: 2 }, { a: 3 }, { a: 4 }, { a: 5 }, { a: 6 }]",
		"INSERT ns::s [{ ts: 1, val: 1 }, { ts: 2, val: 2 }, { ts: 3, val: 3 }, { ts: 4, val: 4 }, { ts: 5, val: 5 }, { ts: 6, val: 6 }]",
	]);
	let mut q = db.query();
	let sources = [
		(db.id(&mut Transaction::Query(&mut q), Kind::Table, "t"), "ns::t"),
		(db.id(&mut Transaction::Query(&mut q), Kind::View, "v"), "ns::v"),
		(db.id(&mut Transaction::Query(&mut q), Kind::RingBuffer, "rb"), "ns::rb"),
		(db.id(&mut Transaction::Query(&mut q), Kind::Series, "s"), "ns::s"),
	];
	let cases: [(u64, Vec<usize>); 6] = [
		(1, vec![1, 1, 1, 1, 1, 1]),
		(2, vec![2, 2, 2]),
		(3, vec![3, 3]),
		(5, vec![5, 1]),
		(6, vec![6]),
		(7, vec![6]),
	];
	for (source, name) in sources {
		let from = db.from(&mut Transaction::Query(&mut q), name);
		for (batch_size, expected) in &cases {
			let (v, changes) = db.snapshot(Transaction::Query(&mut q), &[source], *batch_size);
			assert_eq!(&chunk_sizes(&changes), expected, "{name} at batch_size {batch_size}");
			assert_matches_from(&changes, source, v, &from, &DROPPED);
		}
	}
}

#[test]
fn chunks_over_a_table_with_deleted_rows_have_no_gap_or_duplicate() {
	// Deleted rows leave holes in the key range; a resume that counts holes as rows would lose or repeat rows.
	let db = Db::new();
	db.commit(&[
		"CREATE NAMESPACE ns",
		"CREATE TABLE ns::t { id: int32, v: int32 }",
		"INSERT ns::t [{ id: 1, v: 1 }, { id: 2, v: 2 }, { id: 3, v: 3 }, { id: 4, v: 4 }, { id: 5, v: 5 }, { id: 6, v: 6 }, { id: 7, v: 7 }, { id: 8, v: 8 }, { id: 9, v: 9 }, { id: 10, v: 10 }]",
	]);
	db.commit(&["DELETE ns::t FILTER { id == 2 or id == 3 or id == 4 or id == 7 }"]);
	let mut q = db.query();
	let t = db.id(&mut Transaction::Query(&mut q), Kind::Table, "t");
	let from = db.from(&mut Transaction::Query(&mut q), "ns::t");
	for batch_size in [1, 2, 3, 4, 6, 7] {
		let (v, changes) = db.snapshot(Transaction::Query(&mut q), &[t], batch_size);
		let sizes = chunk_sizes(&changes);
		assert!(
			sizes.iter().all(|&rows| rows as u64 <= batch_size),
			"batch_size {batch_size} gave chunks {sizes:?}"
		);
		assert_matches_from(&changes, t, v, &from, &DROPPED);
		assert_eq!(user_values(&changes), pairs(&[(1, 1), (5, 5), (6, 6), (8, 8), (9, 9), (10, 10)]));
	}
}

fn decoded(db: &Db, tx: &mut Transaction<'_>, changes: &[Chunk]) -> Vec<Chunk> {
	changes.iter()
		.map(|change| {
			let post = post(change);
			let mut columns = Vec::with_capacity(post.layout.columns().len());
			for column in post.layout.columns() {
				let values = row_values(&post.layout, &post.rows, &column.name);
				let Some(id) = dictionary_bound(&column.field_type) else {
					columns.push((column.name.clone(), column.field_type.clone(), values));
					continue;
				};
				let dictionary = db.executor.catalog.find_dictionary(tx, id).unwrap().unwrap();
				let target = dictionary.value_type.clone();
				let ids: Vec<DictionaryEntryId> = values
					.iter()
					.filter_map(|value| match value {
						Value::DictionaryId(entry, _) => Some(*entry),
						_ => None,
					})
					.collect();
				let mut found = match ids.is_empty() {
					true => Vec::new(),
					false => tx.get_from_dictionary(&dictionary, &ids).unwrap(),
				}
				.into_iter();
				assert_eq!(found.len(), ids.len(), "a dictionary get must answer one value per id");
				let decoded = values
					.into_iter()
					.map(|value| match value {
						Value::DictionaryId(..) => found
							.next()
							.unwrap()
							.unwrap_or_else(|| Value::none_of(target.clone())),
						Value::None {
							..
						} => Value::none_of(target.clone()),
						other => panic!("dictionary column {} holds {other:?}", column.name),
					})
					.collect();
				columns.push((column.name.clone(), FieldType::from(target), decoded));
			}
			let (layout, rows) = typed_rows(columns).unwrap();
			Chunk {
				change: change.change.clone(),
				post: ResultSet {
					layout: Arc::new(layout),
					rows: Rows::new(rows),
					op: None,
				},
			}
		})
		.collect()
}

fn dictionary_of(changes: &[Chunk], column: &str) -> Vec<Option<DictionaryId>> {
	changes.iter()
		.map(|change| {
			let post = post(change);
			let index = post.layout.position(column).unwrap();
			dictionary_bound(&post.layout.columns()[index].field_type)
		})
		.collect()
}

fn dictionary_bound(field_type: &FieldType) -> Option<DictionaryId> {
	match field_type.value_type {
		ValueType::DictionaryId(_) => field_type.dictionary_id,
		_ => None,
	}
}

#[test]
fn dictionary_columns_hand_over_ids_that_decode_to_what_from_shows() {
	// Live changes carry ids and every reader decodes at its entry; a decoded snapshot would be read as ids again.
	let db = Db::new();
	db.commit(&[
		"CREATE NAMESPACE ns",
		"CREATE DICTIONARY ns::syms FOR utf8 AS uint16",
		"CREATE TABLE ns::t { id: int32, sym: utf8 with { dictionary: ns::syms } }",
		"CREATE TRANSACTIONAL VIEW ns::v { id: int32, sym: utf8 with { dictionary: ns::syms } } AS { FROM ns::t }",
		"CREATE RINGBUFFER ns::rb { id: int32, sym: utf8 with { dictionary: ns::syms } } WITH { capacity: 10 }",
		"CREATE SERIES ns::s { id: int64, sym: utf8 with { dictionary: ns::syms } } WITH { key: id }",
		"INSERT ns::t [{ id: 1, sym: 'sol' }, { id: 2, sym: 'eth' }, { id: 3, sym: 'sol' }]",
		"INSERT ns::rb [{ id: 1, sym: 'sol' }, { id: 2, sym: 'eth' }, { id: 3, sym: 'sol' }]",
		"INSERT ns::s [{ id: 1, sym: 'sol' }, { id: 2, sym: 'eth' }, { id: 3, sym: 'sol' }]",
	]);
	db.commit(&[
		"UPDATE ns::t { sym: 'btc' } FILTER { id == 2 }",
		"UPDATE ns::rb { sym: 'btc' } FILTER { id == 2 }",
		"UPDATE ns::s { sym: 'btc' } FILTER { id == 2 }",
	]);
	let mut q = db.query();
	let t = db.id(&mut Transaction::Query(&mut q), Kind::Table, "t");
	let v_ = db.id(&mut Transaction::Query(&mut q), Kind::View, "v");
	let rb = db.id(&mut Transaction::Query(&mut q), Kind::RingBuffer, "rb");
	let s = db.id(&mut Transaction::Query(&mut q), Kind::Series, "s");
	let syms = match db.id(&mut Transaction::Query(&mut q), Kind::Dictionary, "syms") {
		ObjectId::Dictionary(id) => id,
		other => panic!("syms is a dictionary, got {other:?}"),
	};
	let (v, changes) = db.snapshot(Transaction::Query(&mut q), &[t, v_, rb, s], 2);
	let symbols = [text("sol"), text("btc"), text("sol")];
	for (source, name, id) in [
		(t, "ns::t", Value::Int32 as fn(i32) -> Value),
		(v_, "ns::v", Value::Int32 as fn(i32) -> Value),
		(rb, "ns::rb", Value::Int32 as fn(i32) -> Value),
		(s, "ns::s", (|id| Value::Int64(id as i64)) as fn(i32) -> Value),
	] {
		let own: Vec<Chunk> = changes
			.iter()
			.filter(|change| change.origin == ChangeOrigin::Object(source))
			.cloned()
			.collect();
		assert!(!own.is_empty(), "{name} must hand over its rows");
		assert!(
			dictionary_of(&own, "sym").iter().all(|bound| *bound == Some(syms)),
			"{name} must hand over sym as ids bound to ns::syms, got {:?}",
			dictionary_of(&own, "sym")
		);
		let own = decoded(&db, &mut Transaction::Query(&mut q), &own);
		let from = db.from(&mut Transaction::Query(&mut q), name);
		assert_matches_from(&own, source, v, &from, &DROPPED);
		let expected: Vec<Vec<Value>> = symbols
			.iter()
			.enumerate()
			.map(|(index, sym)| vec![id(index as i32 + 1), sym.clone()])
			.collect();
		assert_eq!(user_values(&own), expected, "{name} ids must decode to its symbols");
	}
}

#[test]
fn a_source_kind_without_a_scan_node_is_an_error_not_a_panic() {
	// Consumers must leave queues, dictionaries and virtual tables out; if one slips in, the run must fail loud.
	let db = Db::new();
	db.commit(&[
		"CREATE NAMESPACE ns",
		"CREATE QUEUE ns::q { id: int32 } WITH { fifo: {} }",
		"CREATE DICTIONARY ns::syms FOR utf8 AS uint16",
	]);
	let mut q = db.query();
	let queue = db.id(&mut Transaction::Query(&mut q), Kind::Queue, "q");
	let dictionary = db.id(&mut Transaction::Query(&mut q), Kind::Dictionary, "syms");
	for source in [queue, dictionary, ObjectId::vtable(TABLES)] {
		let (result, changes) = db.backfill(Transaction::Query(&mut q), &[source], 2);
		let err = result.unwrap_err();
		assert_eq!(err.0.code, "INTERNAL_ERROR", "{source:?}: {err:?}");
		assert!(err.0.message.contains("has no row scan node"), "{source:?}: {}", err.0.message);
		assert!(changes.is_empty());
	}
}

#[test]
fn an_unscannable_source_stops_the_run_after_the_sources_before_it() {
	// run stops at the first error; a later source must never be scanned after an earlier one failed.
	let db = Db::new();
	db.commit(&[
		"CREATE NAMESPACE ns",
		"CREATE TABLE ns::t { id: int32, v: int32 }",
		"CREATE QUEUE ns::q { id: int32 } WITH { fifo: {} }",
		"CREATE DICTIONARY ns::syms FOR utf8 AS uint16",
		"CREATE SERIES ns::s { ts: int64, val: int32 } WITH { key: ts }",
		"INSERT ns::t [{ id: 1, v: 10 }, { id: 2, v: 20 }, { id: 3, v: 30 }]",
		"INSERT ns::s [{ ts: 1, val: 1 }]",
	]);
	let mut q = db.query();
	let t = db.id(&mut Transaction::Query(&mut q), Kind::Table, "t");
	let queue = db.id(&mut Transaction::Query(&mut q), Kind::Queue, "q");
	let dictionary = db.id(&mut Transaction::Query(&mut q), Kind::Dictionary, "syms");
	let s = db.id(&mut Transaction::Query(&mut q), Kind::Series, "s");
	let (result, changes) = db.backfill(Transaction::Query(&mut q), &[queue, t], 2);
	assert_eq!(result.unwrap_err().0.code, "INTERNAL_ERROR");
	assert!(changes.iter().all(|change| change.origin == ChangeOrigin::Object(t)));
	assert_eq!(
		user_values(&changes),
		pairs(&[(1, 10), (2, 20), (3, 30)]),
		"the table before the queue is scanned in full"
	);
	let (result, changes) = db.backfill(Transaction::Query(&mut q), &[s, dictionary], 2);
	assert_eq!(result.unwrap_err().0.code, "INTERNAL_ERROR");
	assert!(changes.is_empty(), "the series after the dictionary must not be scanned, got {changes:?}");
}

#[test]
fn a_dropped_or_missing_source_is_an_error() {
	// A source id from a stale set must fail, never read as an empty source and silently seed an empty view.
	let db = Db::new();
	db.commit(&["CREATE NAMESPACE ns", "CREATE TABLE ns::gone { id: int32 }", "INSERT ns::gone [{ id: 1 }]"]);
	let mut before = db.query();
	let gone = db.id(&mut Transaction::Query(&mut before), Kind::Table, "gone");
	db.commit(&["DROP TABLE ns::gone"]);
	let mut q = db.query();
	let (result, changes) = db.backfill(Transaction::Query(&mut q), &[gone], 2);
	assert!(result.is_err(), "a dropped table must be an error, got {result:?}");
	assert!(changes.is_empty());
	let (result, changes) =
		db.backfill(Transaction::Query(&mut q), &[ObjectId::table(TableId::persistent(987_654))], 2);
	assert!(result.is_err(), "a table id that never existed must be an error, got {result:?}");
	assert!(changes.is_empty());
}

#[test]
fn an_error_from_consume_propagates_unchanged_and_stops_the_run() {
	// A failing consumer must abort the backfill with its own error, never swallowed or rewrapped.
	let db = Db::new();
	six_rows(&db);
	let mut q = db.query();
	let t = db.id(&mut Transaction::Query(&mut q), Kind::Table, "t");
	let mut calls = 0;
	let result = run(db.executor.services(), Transaction::Query(&mut q), &set(&[t]), size(2), |_, _, _| {
		calls += 1;
		Err(error("TEST_CONSUME"))
	});
	assert_eq!(result.unwrap_err().0.code, "TEST_CONSUME");
	assert_eq!(calls, 1, "no chunk may be handed over after consume failed");
}

#[test]
fn empty_sources_give_no_changes_and_still_return_v() {
	// An empty source must not produce an empty Change or an error; the consumer still needs V for its cursor.
	let db = Db::new();
	db.commit(&[
		"CREATE NAMESPACE ns",
		"CREATE TABLE ns::t { id: int32 }",
		"CREATE TABLE ns::cleared { id: int32 }",
		"CREATE TRANSACTIONAL VIEW ns::v { id: int32 } AS { FROM ns::t }",
		"CREATE DEFERRED VIEW ns::dv { id: int32 } AS { FROM ns::t }",
		"CREATE RINGBUFFER ns::rb { a: int32 } WITH { capacity: 10 }",
		"CREATE RINGBUFFER ns::drained { a: int32 } WITH { capacity: 10 }",
		"CREATE SERIES ns::s { ts: int64, val: int32 } WITH { key: ts }",
		"INSERT ns::cleared [{ id: 1 }, { id: 2 }]",
		"INSERT ns::drained [{ a: 1 }, { a: 2 }]",
	]);
	db.commit(&["DELETE ns::cleared FILTER { id > 0 }", "DELETE ns::drained FILTER { a > 0 }"]);
	let mut q = db.query();
	let sources = [
		db.id(&mut Transaction::Query(&mut q), Kind::Table, "t"),
		db.id(&mut Transaction::Query(&mut q), Kind::Table, "cleared"),
		db.id(&mut Transaction::Query(&mut q), Kind::View, "v"),
		db.id(&mut Transaction::Query(&mut q), Kind::View, "dv"),
		db.id(&mut Transaction::Query(&mut q), Kind::RingBuffer, "rb"),
		db.id(&mut Transaction::Query(&mut q), Kind::RingBuffer, "drained"),
		db.id(&mut Transaction::Query(&mut q), Kind::Series, "s"),
	];
	for source in sources {
		let (v, changes) = db.snapshot(Transaction::Query(&mut q), &[source], 2);
		assert_eq!(v, q.version(), "{source:?}");
		assert!(changes.is_empty(), "{source:?} is empty but gave {changes:?}");
	}
	let (v, changes) = db.snapshot(Transaction::Query(&mut q), &sources, 1);
	assert_eq!(v, q.version());
	assert!(changes.is_empty());
}

#[test]
fn a_raw_scan_of_an_empty_source_ends_after_at_most_one_empty_chunk() {
	// A scan that never returns None on an empty source would hang every backfill over it.
	let db = Db::new();
	db.commit(&[
		"CREATE NAMESPACE ns",
		"CREATE TABLE ns::t { id: int32 }",
		"CREATE TRANSACTIONAL VIEW ns::v { id: int32 } AS { FROM ns::t }",
		"CREATE RINGBUFFER ns::rb { a: int32 } WITH { capacity: 10 }",
		"CREATE SERIES ns::s { ts: int64, val: int32 } WITH { key: ts }",
	]);
	let mut q = db.query();
	let sources = [
		db.id(&mut Transaction::Query(&mut q), Kind::Table, "t"),
		db.id(&mut Transaction::Query(&mut q), Kind::View, "v"),
		db.id(&mut Transaction::Query(&mut q), Kind::RingBuffer, "rb"),
		db.id(&mut Transaction::Query(&mut q), Kind::Series, "s"),
	];
	let mut scan = db.raw_scan(Transaction::Query(&mut q));
	for source in sources {
		scan.open(source, size(4)).unwrap();
		let mut empties = 0;
		loop {
			match scan.next().unwrap() {
				None => break,
				Some(chunk) => {
					assert_eq!(chunk.1.len(), 0, "{source:?} is empty but gave rows");
					empties += 1;
					assert!(empties <= 1, "{source:?} kept giving empty chunks instead of ending");
				}
			}
		}
	}
}

#[test]
fn a_raw_scan_pulled_before_any_open_is_an_internal_error() {
	// A pull with no source opened is a caller bug; it must surface as an error, not a panic or an empty result.
	let db = Db::new();
	let mut q = db.query();
	let mut scan = db.raw_scan(Transaction::Query(&mut q));
	let err = scan.next().unwrap_err();
	assert_eq!(err.0.code, "INTERNAL_ERROR", "{err:?}");
}

#[test]
fn a_refused_open_keeps_pulling_the_source_already_open() {
	// A failed open that dropped the open source would lose its remaining rows in the fault sweep.
	let db = Db::new();
	db.commit(&[
		"CREATE NAMESPACE ns",
		"CREATE TABLE ns::t { id: int32, v: int32 }",
		"CREATE QUEUE ns::q { id: int32 } WITH { fifo: {} }",
		"INSERT ns::t [{ id: 1, v: 10 }, { id: 2, v: 20 }, { id: 3, v: 30 }]",
	]);
	let mut q = db.query();
	let t = db.id(&mut Transaction::Query(&mut q), Kind::Table, "t");
	let queue = db.id(&mut Transaction::Query(&mut q), Kind::Queue, "q");
	let expected: BTreeSet<RowNumber> = {
		let mut own = db.query();
		let from = db.from(&mut Transaction::Query(&mut own), "ns::t");
		from.iter().flat_map(row_numbers).collect()
	};
	let mut scan = db.raw_scan(Transaction::Query(&mut q));
	scan.open(t, size(1)).unwrap();
	let mut seen = Vec::new();
	let first = scan.next().unwrap().expect("a table with rows must give a first chunk");
	seen.extend(row_numbers(&normalized(ResultSet {
		layout: Arc::new(first.0),
		rows: Rows::new(first.1),
		op: None,
	})));
	assert!(scan.open(queue, size(1)).is_err());
	while let Some(chunk) = scan.next().unwrap() {
		if !chunk.1.is_empty() {
			seen.extend(row_numbers(&normalized(ResultSet {
				layout: Arc::new(chunk.0),
				rows: Rows::new(chunk.1),
				op: None,
			})));
		}
	}
	assert_eq!(seen.len(), 3, "every row of the open table must still arrive exactly once, got {seen:?}");
	assert_eq!(seen.into_iter().collect::<BTreeSet<_>>(), expected);
}

#[test]
fn consume_can_write_through_the_scan_transaction_into_the_same_commit() {
	// Writes made from consume must land in the scanned txn and commit with it.
	let db = Db::new();
	db.commit(&[
		"CREATE NAMESPACE ns",
		"CREATE TABLE ns::t { id: int32, v: int32 }",
		"CREATE TABLE ns::out { id: int32 }",
		"INSERT ns::t [{ id: 1, v: 10 }, { id: 2, v: 20 }, { id: 3, v: 30 }]",
	]);
	let mut txn = db.admin();
	let t = db.id(&mut Transaction::Admin(&mut txn), Kind::Table, "t");
	let executor = db.executor.clone();
	let mut chunks = 0;
	run(db.executor.services(), Transaction::Admin(&mut txn), &set(&[t]), size(1), |scan, change, layout| {
		chunks += 1;
		for row in rows_of(post(&chunk(change, layout))) {
			let Value::Int32(id) = row.values[0] else {
				panic!("id must be int32, got {:?}", row.values[0]);
			};
			let rql = format!("INSERT ns::out [{{ id: {id} }}]");
			if let Some(e) = executor.rql(scan.transaction(), &rql, Params::default()).error {
				return Err(e);
			}
		}
		Ok(())
	})
	.unwrap();
	assert_eq!(chunks, 3);
	txn.commit().unwrap();
	let mut q = db.query();
	let expected: Vec<Vec<Value>> = [1, 2, 3].iter().map(|&id| vec![Value::Int32(id)]).collect();
	assert_eq!(from_user_values(&db.from(&mut Transaction::Query(&mut q), "ns::out")), expected);
	assert_eq!(
		from_user_values(&db.from(&mut Transaction::Query(&mut q), "ns::t")),
		pairs(&[(1, 10), (2, 20), (3, 30)])
	);
}

#[cfg(feature = "testing")]
#[derive(Clone, Copy, PartialEq)]
enum Point {
	Open,
	Next(u64),
}

#[cfg(feature = "testing")]
struct CommitDuring {
	db: Weak<Db>,
	point: Point,
	statements: &'static [&'static str],
	landed: Mutex<Option<CommitVersion>>,
}

#[cfg(feature = "testing")]
impl CommitDuring {
	fn install(db: &Arc<Db>, point: Point, statements: &'static [&'static str]) -> Arc<Self> {
		// Registered in the engine IoC so run() wraps the adapter exactly as the production hook path does.
		let hook = Arc::new(Self {
			db: Arc::downgrade(db),
			point,
			statements,
			landed: Mutex::new(None),
		});
		db.executor.ioc.register_service(InstalledScanHooks(hook.clone()));
		hook
	}

	fn land(&self) {
		let mut landed = self.landed.lock();
		if landed.is_none() {
			let db = self.db.upgrade().expect("the db must outlive the backfill run its hook fires in");
			*landed = Some(db.commit(self.statements));
		}
	}

	fn landed(&self) -> CommitVersion {
		self.landed.lock().expect("the hook must fire, else run() ignores the installed scan hooks")
	}
}

#[cfg(feature = "testing")]
impl ScanHooks for CommitDuring {
	fn during_open(&self, _source: ObjectId) {
		if self.point == Point::Open {
			self.land();
		}
	}

	fn during_next(&self, _source: ObjectId, pull: u64) {
		if self.point == Point::Next(pull) {
			self.land();
		}
	}
}

#[cfg(feature = "testing")]
#[test]
fn a_write_committed_between_chunks_is_invisible_to_a_query_scan() {
	// A per-chunk re-read at latest would leak the concurrent insert, update and delete into later chunks.
	let db = Arc::new(Db::new());
	six_rows(&db);
	let hook = CommitDuring::install(&db, Point::Next(1), CONCURRENT);
	let mut q = db.query();
	let t = db.id(&mut Transaction::Query(&mut q), Kind::Table, "t");
	let (v, changes) = db.snapshot(Transaction::Query(&mut q), &[t], 2);
	assert!(hook.landed() > v, "the hook commit must land after V");
	assert_eq!(chunk_sizes(&changes), vec![2, 2, 2]);
	assert_eq!(user_values(&changes), pairs(&[(1, 10), (2, 20), (3, 30), (4, 40), (5, 50), (6, 60)]));
	let from = db.from(&mut Transaction::Query(&mut q), "ns::t");
	assert_matches_from(&changes, t, v, &from, &DROPPED);
	let mut fresh = db.query();
	assert_eq!(
		from_user_values(&db.from(&mut Transaction::Query(&mut fresh), "ns::t")),
		pairs(&[(1, 11), (2, 20), (5, 50), (6, 61), (7, 70), (8, 80)]),
		"the concurrent commit must really have landed"
	);
}

#[cfg(feature = "testing")]
#[test]
fn a_write_committed_between_chunks_is_invisible_to_an_admin_scan_that_still_sees_its_own_rows() {
	// A write txn scans at its read version plus its own writes, never at latest.
	let db = Arc::new(Db::new());
	six_rows(&db);
	let hook = CommitDuring::install(&db, Point::Next(2), CONCURRENT);
	let mut txn = db.admin();
	db.exec(&mut txn, "INSERT ns::t [{ id: 10, v: 100 }]");
	let t = db.id(&mut Transaction::Admin(&mut txn), Kind::Table, "t");
	let (v, changes) = db.snapshot(Transaction::Admin(&mut txn), &[t], 1);
	assert!(hook.landed() > v, "the hook commit must land after V");
	assert_eq!(chunk_sizes(&changes), vec![1; 7]);
	assert_eq!(user_values(&changes), pairs(&[(1, 10), (2, 20), (3, 30), (4, 40), (5, 50), (6, 60), (10, 100)]));
	txn.rollback().unwrap();
}

#[cfg(feature = "testing")]
#[test]
fn a_write_committed_while_the_source_opens_is_invisible() {
	// during_open runs after V is fixed; building the scan node must not move the read version forward.
	let db = Arc::new(Db::new());
	six_rows(&db);
	let hook = CommitDuring::install(&db, Point::Open, CONCURRENT);
	let mut q = db.query();
	let t = db.id(&mut Transaction::Query(&mut q), Kind::Table, "t");
	let (v, changes) = db.snapshot(Transaction::Query(&mut q), &[t], 4);
	assert!(hook.landed() > v, "the hook commit must land after V");
	assert_eq!(user_values(&changes), pairs(&[(1, 10), (2, 20), (3, 30), (4, 40), (5, 50), (6, 60)]));
}

#[cfg(feature = "testing")]
#[test]
fn the_seed_scope_shuts_down_once_a_db_with_an_installed_hook_drops() {
	// A hook that owns its db through the engine IoC is a cycle that keeps the seed scope alive forever.
	let db = Arc::new(Db::new());
	six_rows(&db);
	let hook = CommitDuring::install(&db, Point::Next(1), CONCURRENT);
	let scope = db.multi.spawner().cancellation_token().expect("the seed scope is alive while the db is");
	let mut q = db.query();
	let t = db.id(&mut Transaction::Query(&mut q), Kind::Table, "t");
	let (v, _) = db.snapshot(Transaction::Query(&mut q), &[t], 2);
	assert!(hook.landed() > v, "the hook must fire so the test covers a used hook, not just an installed one");
	drop(q);
	drop(hook);
	drop(db);
	assert!(scope.is_cancelled(), "the seed scope must shut down once the db drops");
}
