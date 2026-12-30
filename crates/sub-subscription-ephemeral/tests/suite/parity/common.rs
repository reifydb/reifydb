// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

// Hydration-parity harness. Subscribing with hydration enabled replays existing source rows in bulk at a pinned
// version, which must produce the same sink output as replaying the same rows incrementally over commit log. The
// comparison is on sink output only; failure messages carry the seed and rows for repro.

#![allow(dead_code)]

use std::collections::BTreeMap;

use rand::{RngExt, SeedableRng, rngs::StdRng};
use reifydb::Params;
use reifydb_codec::row::{layout::RowLayout, view::Row as EncodedRow};
use reifydb_engine_api::ephemeral_subscription::EphemeralSubscriptionServiceRef;
use reifydb_engine_impl::engine::EngineInternals;
use reifydb_model::interface::catalog::{
	ephemeral_subscription::{EphemeralSubscribeOptions, EphemeralSubscribeOutcome, EphemeralSubscriptionRows},
	id::ephemeral_subscription::EphemeralSubscriptionId,
};
use reifydb_sub_subscription_ephemeral::subsystem::EphemeralSubscriptionSubsystem;
use reifydb_subscription::store::commits::Commits;
use reifydb_testing::{
	db::TestDb,
	flow::rows::{row_values, typed_columns},
	prelude::*,
};
use reifydb_transaction_api::staged::StagedBatch;
use reifydb_value::{
	error::ValueError,
	value::{
		Value, change_op::ChangeOp, duration::Duration, ephemeral_subscription::hydrate_rows::HydrateRows,
		identity::IdentityId, row_number::RowNumber, system_columns::SystemColumn,
		value_type::field::FieldType,
	},
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Row {
	pub id: i32,
	pub qty: i32,
	pub ts_ms: i64,
}

pub fn extract_sub_id(outcome: EphemeralSubscribeOutcome) -> EphemeralSubscriptionId {
	match outcome {
		EphemeralSubscribeOutcome::Local {
			id,
		} => id,
		EphemeralSubscribeOutcome::Remote {
			address,
			..
		} => panic!("expected a local subscription, got a remote one at {}", address),
	}
}

pub fn make_db() -> TestDb {
	let db = TestDb::builder().running_clock().memory();
	db.admin("CREATE NAMESPACE app");
	db.admin("CREATE TABLE app::t { id: int32, qty: int32, ts_ms: int64 }");
	db.admin("CREATE TABLE app::other { id: int32, qty: int32, ts_ms: int64 }");
	db
}

pub fn insert_all_at_once(db: &TestDb, rows: &[Row]) {
	if rows.is_empty() {
		return;
	}
	let mut stmt = String::from("INSERT app::t [");
	for (i, r) in rows.iter().enumerate() {
		if i > 0 {
			stmt.push(',');
		}
		stmt.push_str(&format!("{{id: {}, qty: {}, ts_ms: {}}}", r.id, r.qty, r.ts_ms));
	}
	stmt.push(']');
	db.command(&stmt);
}

pub fn insert_stmt(r: &Row) -> String {
	format!("INSERT app::t [{{id: {}, qty: {}, ts_ms: {}}}]", r.id, r.qty, r.ts_ms)
}

pub fn insert_one_at_a_time(db: &TestDb, rows: &[Row]) {
	for r in rows {
		db.command(&insert_stmt(r));
	}
}

pub fn drain_sub(db: &TestDb, sub_id: EphemeralSubscriptionId) -> Vec<StagedBatch> {
	let subsystem = db.subsystem::<EphemeralSubscriptionSubsystem>().expect("subscription subsystem present");
	let store = subsystem.store();
	store.drain(&sub_id, Commits::new(usize::MAX)).into_iter().flatten().collect()
}

pub fn wait_for_consumer_caught_up(db: &TestDb) {
	let target = db.progress().tx().current().expect("current version");
	let timeout = Duration::from_seconds(10).unwrap();
	if !db.progress().reader().wait_for_ephemeral_subscription(target, timeout) {
		panic!(
			"commit log consumer did not reach {:?} within {:?} (current consumer = {:?})",
			target,
			timeout,
			db.progress().reader().ephemeral_subscription()
		);
	}
}

pub fn drain_after_consumer_caught_up(db: &TestDb, sub_id: EphemeralSubscriptionId) -> Vec<StagedBatch> {
	wait_for_consumer_caught_up(db);
	drain_sub(db, sub_id)
}

pub fn normalize(batches: Vec<StagedBatch>) -> Vec<(i32, i32, i64)> {
	// For subscriptions that preserve the source schema: replays each batch's op (Insert, Update, Remove)
	// against a RowNumber-keyed map to reduce the diff sequence to the final sink state.
	let mut state: BTreeMap<RowNumber, (i32, i32, i64)> = BTreeMap::new();
	for StagedBatch {
		op,
		layout,
		rows,
		..
	} in batches
	{
		let cols = collect_rows(&layout, &rows).unwrap();
		let id_col = column_values(&cols, "id").unwrap();
		let qty_col = column_values(&cols, "qty").unwrap();
		let ts_col = column_values(&cols, "ts_ms").unwrap();
		let (Some(id_col), Some(qty_col), Some(ts_col)) = (id_col, qty_col, ts_col) else {
			let names: Vec<&str> = cols.columns.iter().map(|(name, _, _)| name.as_str()).collect();
			panic!("expected columns id, qty, ts_ms but found {:?}", names);
		};
		for i in 0..cols.num_rows() {
			let id = match id_col.get_value(i) {
				Value::Int32(v) => v,
				other => panic!("expected Int32 id, got {:?}", other),
			};
			let qty = match qty_col.get_value(i) {
				Value::Int32(v) => v,
				other => panic!("expected Int32 qty, got {:?}", other),
			};
			let ts = match ts_col.get_value(i) {
				Value::Int64(v) => v,
				other => panic!("expected Int64 ts_ms, got {:?}", other),
			};
			let rn = if row_numbers(&cols).unwrap().is_empty() {
				RowNumber(0)
			} else {
				row_numbers(&cols).unwrap()[i]
			};
			match op {
				ChangeOp::Insert | ChangeOp::Update | ChangeOp::Enter => {
					state.insert(rn, (id, qty, ts));
				}
				ChangeOp::Remove | ChangeOp::Leave => {
					state.remove(&rn);
				}
			}
		}
	}
	let mut out: Vec<(i32, i32, i64)> = state.into_values().collect();
	out.sort();
	out
}

pub fn normalize_aggregated(batches: Vec<StagedBatch>) -> Vec<Vec<(String, String)>> {
	// For output schemas that are not (id, qty, ts_ms): captures every column as (name, debug value) so the
	// comparison works whatever shape the operator emits.
	let mut out: Vec<Vec<(String, String)>> = Vec::new();
	for StagedBatch {
		layout,
		rows,
		..
	} in batches
	{
		let cols = collect_rows(&layout, &rows).unwrap();
		let mut row_records: Vec<Vec<(String, String)>> = vec![Vec::new(); cols.num_rows()];
		for (name, _, values) in &cols.columns {
			let col = ColumnValues(values.clone());
			let name = name.to_string();
			for (i, record) in row_records.iter_mut().enumerate() {
				let v = format!("{:?}", col.get_value(i));
				record.push((name.clone(), v.clone()));
			}
		}
		for mut rec in row_records {
			rec.sort();
			out.push(rec);
		}
	}
	out.sort();
	out
}

fn hydrating(rows: u64) -> EphemeralSubscribeOptions {
	EphemeralSubscribeOptions {
		rows: EphemeralSubscriptionRows {
			hydrate: Some(HydrateRows::new(rows)),
			rows_max: None,
		},
		..EphemeralSubscribeOptions::default()
	}
}

pub fn run_path_snapshot(rql: &str, rows: &[Row]) -> Vec<StagedBatch> {
	// Path A: bulk-insert in one commit, then subscribe, then hydrate.
	let db = make_db();
	insert_all_at_once(&db, rows);

	let outcome = db
		.engine()
		.ephemeral_subscribe_as(IdentityId::root(), rql, Params::None, hydrating(100_000))
		.expect("subscribe as root");
	let sub_id = extract_sub_id(outcome);

	let engine = db.engine().clone();
	let (_, lease) = engine.acquire_current_snapshot_lease().expect("acquire lease");
	let services = engine.services();
	let sub_service = services.ioc.resolve::<EphemeralSubscriptionServiceRef>().expect("resolve service");

	let outcome = sub_service.hydrate(sub_id, IdentityId::root(), lease).expect("hydrate");

	let mut all = outcome.batches;
	all.extend(drain_after_consumer_caught_up(&db, sub_id));
	all
}

pub fn run_path_hydrate_then_live(rql: &str, hydrated: &[Row], live: &[Row]) -> Vec<StagedBatch> {
	let commands: Vec<String> = live.iter().map(insert_stmt).collect();
	run_path_hydrate_then_commands(rql, hydrated, &commands)
}

pub fn run_path_hydrate_then_commands(rql: &str, hydrated: &[Row], commands: &[String]) -> Vec<StagedBatch> {
	// Operator state seeded from the hydration snapshot must stay correct against the live changes after it.
	let db = make_db();
	insert_all_at_once(&db, hydrated);

	let outcome = db
		.engine()
		.ephemeral_subscribe_as(IdentityId::root(), rql, Params::None, hydrating(100_000))
		.expect("subscribe as root");
	let sub_id = extract_sub_id(outcome);

	let engine = db.engine().clone();
	let (_, lease) = engine.acquire_current_snapshot_lease().expect("acquire lease");
	let services = engine.services();
	let sub_service = services.ioc.resolve::<EphemeralSubscriptionServiceRef>().expect("resolve service");

	let outcome = sub_service.hydrate(sub_id, IdentityId::root(), lease).expect("hydrate");

	let mut all = outcome.batches;
	all.extend(drain_after_consumer_caught_up(&db, sub_id));

	for command in commands {
		db.idle_for_advancing(Duration::from_milliseconds_const(1));
		db.command(command);
	}
	all.extend(drain_after_consumer_caught_up(&db, sub_id));
	all
}

pub fn announced_leaves(batches: &[StagedBatch]) -> Vec<i32> {
	// Final state cannot tell an eviction cursor running forwards from one running backwards, only this order can.
	announced_ids(batches, ChangeOp::Leave)
}

pub fn announced_enters(batches: &[StagedBatch]) -> Vec<i32> {
	// The order rows reach a subscriber is part of the contract, so it must be asserted, not inferred from state.
	announced_ids(batches, ChangeOp::Enter)
}

fn announced_ids(batches: &[StagedBatch], want_op: ChangeOp) -> Vec<i32> {
	let mut out: Vec<i32> = Vec::new();
	for StagedBatch {
		op,
		layout,
		rows,
		..
	} in batches
	{
		let cols = &collect_rows(&layout, &rows).unwrap();
		if *op != want_op {
			continue;
		}
		let id_col = column_values(cols, "id").unwrap().expect("id column");
		for i in 0..cols.num_rows() {
			match id_col.get_value(i) {
				Value::Int32(v) => out.push(v),
				other => panic!("expected Int32 id, got {:?}", other),
			}
		}
	}
	out
}

pub fn run_path_incremental(rql: &str, rows: &[Row]) -> Vec<StagedBatch> {
	// Path B: subscribe on an empty table, insert one row at a time, let commit log catch up.
	let db = make_db();

	let outcome = db
		.engine()
		.ephemeral_subscribe_as(IdentityId::root(), rql, Params::None, EphemeralSubscribeOptions::default())
		.expect("subscribe as root");
	let sub_id = extract_sub_id(outcome);

	insert_one_at_a_time(&db, rows);

	drain_after_consumer_caught_up(&db, sub_id)
}

pub fn create_ephemeral_subscription_error(rql: &str) -> reifydb_value::error::Diagnostic {
	// Negative path: the operator is expected to fall outside the subscription allowlist.
	let db = make_db();
	db.engine()
		.ephemeral_subscribe_as(IdentityId::root(), rql, Params::None, EphemeralSubscribeOptions::default())
		.err()
		.expect("expected the subscription to be rejected by the compiler")
		.diagnostic()
}

pub fn random_rows(seed: u64, count: usize, id_max: i32) -> Vec<Row> {
	let mut rng = StdRng::seed_from_u64(seed);
	(0..count)
		.map(|_| Row {
			id: rng.random_range(1..=id_max),
			qty: rng.random_range(0..1000),
			ts_ms: rng.random_range(0..1_000_000),
		})
		.collect()
}

pub struct RowBatch {
	columns: Vec<(String, FieldType, Vec<Value>)>,
	row_numbers: Vec<Value>,
	len: usize,
}

impl RowBatch {
	pub fn num_rows(&self) -> usize {
		self.len
	}
}

pub struct ColumnValues(Vec<Value>);

impl ColumnValues {
	pub fn get_value(&self, index: usize) -> Value {
		self.0[index].clone()
	}
}

pub fn collect_rows(layout: &RowLayout, rows: &[EncodedRow]) -> Result<RowBatch, ValueError> {
	let rownum = SystemColumn::RowNumbers.name();
	let row_numbers = match layout.position(rownum) {
		Some(_) => row_values(layout, rows, rownum),
		None => Vec::new(),
	};
	Ok(RowBatch {
		columns: typed_columns(layout, rows),
		row_numbers,
		len: rows.len(),
	})
}

pub fn column_values(batch: &RowBatch, name: &str) -> Result<Option<ColumnValues>, ValueError> {
	Ok(batch.columns
		.iter()
		.find(|(column, _, _)| column == name)
		.map(|(_, _, values)| ColumnValues(values.clone())))
}

pub fn row_numbers(batch: &RowBatch) -> Result<Vec<RowNumber>, ValueError> {
	if batch.row_numbers.iter().all(|value| matches!(value, Value::None { .. })) {
		return Ok(Vec::new());
	}
	Ok(batch.row_numbers
		.iter()
		.map(|value| match value {
			Value::Uint64(number) => RowNumber(*number),
			other => panic!("#rownum holds {other:?}"),
		})
		.collect())
}
