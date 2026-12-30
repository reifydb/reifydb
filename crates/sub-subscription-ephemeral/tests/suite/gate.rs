// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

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
use reifydb_testing::{db::TestDb, flow::rows::typed_columns, prelude::*};
use reifydb_transaction_api::staged::StagedBatch;
use reifydb_value::{
	error::ValueError,
	value::{
		Value, duration::Duration, ephemeral_subscription::hydrate_rows::HydrateRows, identity::IdentityId,
		value_type::field::FieldType,
	},
};

fn extract_sub_id(outcome: EphemeralSubscribeOutcome) -> EphemeralSubscriptionId {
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

fn ephemeral_subscribe(db: &TestDb, hydrate: Option<u64>) -> EphemeralSubscribeOutcome {
	let options = EphemeralSubscribeOptions {
		rows: EphemeralSubscriptionRows {
			hydrate: hydrate.map(HydrateRows::new),
			rows_max: None,
		},
		..EphemeralSubscribeOptions::default()
	};
	db.engine()
		.ephemeral_subscribe_as(IdentityId::root(), "from app::t", Params::None, options)
		.expect("subscribe as root")
}

fn make_db() -> TestDb {
	let db = TestDb::builder().running_clock().memory();
	db.admin("CREATE NAMESPACE app");
	db.admin("CREATE TABLE app::t { id: int32 }");
	db
}

fn drain(db: &TestDb, sub_id: EphemeralSubscriptionId) -> Vec<i32> {
	let subsystem = db.subsystem::<EphemeralSubscriptionSubsystem>().expect("subscription subsystem present");
	let mut out = Vec::new();
	for StagedBatch {
		layout,
		rows,
		..
	} in subsystem.store().drain(&sub_id, Commits::new(usize::MAX)).into_iter().flatten()
	{
		let batch = collect_rows(&layout, &rows).unwrap();
		let id_col = column_values(&batch, "id").unwrap().expect("id column");
		for i in 0..batch.num_rows() {
			match id_col.get_value(i) {
				Value::Int32(v) => out.push(v),
				other => panic!("expected Int32 id, got {:?}", other),
			}
		}
	}
	out
}

fn snapshot_ids(batches: &[StagedBatch]) -> Vec<i32> {
	let mut out = Vec::new();
	for StagedBatch {
		layout,
		rows,
		..
	} in batches
	{
		let batch = &collect_rows(&layout, &rows).unwrap();
		let id_col = column_values(batch, "id").unwrap().expect("id column");
		for i in 0..batch.num_rows() {
			match id_col.get_value(i) {
				Value::Int32(v) => out.push(v),
				other => panic!("expected Int32 id, got {:?}", other),
			}
		}
	}
	out.sort();
	out
}

fn wait_for_consumer_caught_up(db: &TestDb) {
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

#[test]
fn an_ephemeral_subscription_without_hydration_delivers_only_rows_after_registration() {
	// A gate below the seeding version lets the pre-existing row reach the store once the consumer catches up.
	let db = make_db();
	db.command("INSERT app::t [{id: 1}]");

	let sub_id = extract_sub_id(ephemeral_subscribe(&db, None));

	wait_for_consumer_caught_up(&db);

	assert_eq!(
		drain(&db, sub_id),
		Vec::<i32>::new(),
		"a row committed before registration must never be delivered"
	);
}

#[test]
fn an_ephemeral_subscription_with_hydration_delivers_every_row_once_across_the_hand_off() {
	// A row at or below the snapshot must arrive only in it and a later row only live, or one is lost or doubled.
	let db = make_db();
	db.command("INSERT app::t [{id: 1}]");

	let sub_id = extract_sub_id(ephemeral_subscribe(&db, Some(1024)));

	db.command("INSERT app::t [{id: 2}]");
	let engine = db.engine().clone();
	let (_, lease) = engine.acquire_current_snapshot_lease().expect("acquire lease");
	let sub_service = engine.services().ioc.resolve::<EphemeralSubscriptionServiceRef>().expect("resolve service");
	let outcome = sub_service.hydrate(sub_id, IdentityId::root(), lease).expect("hydrate succeeds");

	db.command("INSERT app::t [{id: 3}]");
	wait_for_consumer_caught_up(&db);

	assert_eq!(
		snapshot_ids(&outcome.batches),
		vec![1, 2],
		"the snapshot must hold every row committed up to its version"
	);
	assert_eq!(drain(&db, sub_id), vec![3], "only the row committed after the snapshot may arrive live");
}

#[test]
fn the_gate_admits_changes_committed_after_registration_and_refuses_the_ones_before() {
	// A gate set too high swallows the live stream, so the delivered set must be exact and not merely non-empty.
	let db = make_db();
	db.command("INSERT app::t [{id: 1}]");

	let sub_id = extract_sub_id(ephemeral_subscribe(&db, None));

	db.command("INSERT app::t [{id: 2}]");
	wait_for_consumer_caught_up(&db);

	assert_eq!(drain(&db, sub_id), vec![2], "only the row committed after registration may be delivered");
}

struct RowBatch {
	columns: Vec<(String, FieldType, Vec<Value>)>,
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
	Ok(RowBatch {
		columns: typed_columns(layout, rows),
		len: rows.len(),
	})
}

fn column_values(batch: &RowBatch, name: &str) -> Result<Option<ColumnValues>, ValueError> {
	Ok(batch.columns
		.iter()
		.find(|(column, _, _)| column == name)
		.map(|(_, _, values)| ColumnValues(values.clone())))
}
