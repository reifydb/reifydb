// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::thread;

use reifydb::Params;
use reifydb_codec::row::{layout::RowLayout, view::Row};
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
		Value, duration::Duration, ephemeral_subscription::hydrate_rows::HydrateRows, identity::IdentityId,
		row_number::RowNumber, system_columns::SystemColumn, value_type::field::FieldType,
	},
};

fn ephemeral_subscribe(db: &TestDb, rql: &str, options: EphemeralSubscribeOptions) -> EphemeralSubscriptionId {
	match db.engine()
		.ephemeral_subscribe_as(IdentityId::root(), rql, Params::None, options)
		.expect("subscribe as root")
	{
		EphemeralSubscribeOutcome::Local {
			id,
		} => id,
		EphemeralSubscribeOutcome::Remote {
			address,
			..
		} => panic!("expected a local subscription, got a remote one at {}", address),
	}
}

fn table(db: &TestDb) {
	db.admin("CREATE NAMESPACE app");
	db.admin("CREATE TABLE app::t { id: int32, qty: int32 }");
}

#[test]
fn a_live_ephemeral_subscription_carries_rownum_it_never_names() {
	// Clients key subscription rows by #rownum, so the live feed must carry it although the query never names it.
	let db = TestDb::builder().running_clock().memory();
	table(&db);
	let options = EphemeralSubscribeOptions::default();
	let sub_id = ephemeral_subscribe(&db, "from app::t map { id }", options);

	db.command("INSERT app::t [{id: 10, qty: 1}, {id: 20, qty: 2}]");
	let target = db.progress().tx().current().expect("current version");
	assert!(
		db.progress().reader().wait_for_ephemeral_subscription(target, Duration::from_seconds(10).unwrap()),
		"the subscription consumer must finish the insert"
	);

	let subsystem = db.subsystem::<EphemeralSubscriptionSubsystem>().expect("subscription subsystem present");
	let mut seen: Vec<(i32, u64)> = Vec::new();
	for StagedBatch {
		layout,
		rows,
		..
	} in subsystem.store().drain(&sub_id, Commits::new(usize::MAX)).into_iter().flatten()
	{
		let batch = collect_rows(&layout, &rows).unwrap();
		assert_eq!(
			row_numbers(&batch).unwrap().len(),
			batch.num_rows(),
			"every delivered row must carry its #rownum"
		);
		let id_col = column_values(&batch, "id").unwrap().expect("id column");
		for (i, row_number) in row_numbers(&batch).unwrap().iter().enumerate() {
			match id_col.get_value(i) {
				Value::Int32(id) => seen.push((id, row_number.value())),
				other => panic!("expected Int32 id, got {:?}", other),
			}
		}
	}
	seen.sort();
	assert_eq!(seen, vec![(10, 1), (20, 2)], "each row must carry its own stored row number");
}

#[test]
fn hydration_carries_rownum_it_never_names() {
	// Hydration answers through a plain query, which must still carry the row numbers the feed keys on.
	let db = TestDb::builder().running_clock().memory();
	table(&db);
	db.command("INSERT app::t [{id: 10, qty: 1}, {id: 20, qty: 2}]");

	let options = EphemeralSubscribeOptions {
		rows: EphemeralSubscriptionRows {
			hydrate: Some(HydrateRows::new(1024)),
			rows_max: None,
		},
		..EphemeralSubscribeOptions::default()
	};
	let sub_id = ephemeral_subscribe(&db, "from app::t map { id }", options);
	let engine = db.engine().clone();
	let (_, lease) = engine.acquire_current_snapshot_lease().expect("acquire lease");
	let sub_service = engine.services().ioc.resolve::<EphemeralSubscriptionServiceRef>().expect("resolve service");
	thread::sleep(Duration::from_milliseconds(50).unwrap().to_std());

	let outcome = sub_service.hydrate(sub_id, IdentityId::root(), lease).expect("hydrate succeeds");

	let mut seen: Vec<u64> = Vec::new();
	for StagedBatch {
		layout,
		rows,
		..
	} in &outcome.batches
	{
		let batch = &collect_rows(&layout, &rows).unwrap();
		assert_eq!(
			row_numbers(batch).unwrap().len(),
			batch.num_rows(),
			"every hydrated row must carry its #rownum"
		);
		seen.extend(row_numbers(batch).unwrap().iter().map(|row| row.value()));
	}
	seen.sort();
	assert_eq!(seen, vec![1, 2], "the snapshot must carry the stored row numbers");
}

struct RowBatch {
	columns: Vec<(String, FieldType, Vec<Value>)>,
	row_numbers: Vec<Value>,
	len: usize,
}

impl RowBatch {
	fn num_rows(&self) -> usize {
		self.len
	}
}

struct ColumnValues(Vec<Value>);

impl ColumnValues {
	fn get_value(&self, index: usize) -> Value {
		self.0[index].clone()
	}
}

fn collect_rows(layout: &RowLayout, rows: &[Row]) -> Result<RowBatch, ValueError> {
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

fn column_values(batch: &RowBatch, name: &str) -> Result<Option<ColumnValues>, ValueError> {
	Ok(batch.columns
		.iter()
		.find(|(column, _, _)| column == name)
		.map(|(_, _, values)| ColumnValues(values.clone())))
}

fn row_numbers(batch: &RowBatch) -> Result<Vec<RowNumber>, ValueError> {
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
