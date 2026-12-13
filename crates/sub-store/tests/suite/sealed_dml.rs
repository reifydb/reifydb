// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![cfg(feature = "column")]

use reifydb::{
	Clock, MockClock, RuntimeConfig, embedded as db_embedded,
	testing::db::{TestDb, poll_until},
};
use reifydb_sub_store::subsystem::StorageConfig;
use reifydb_testing_flow::rows::row_values;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::value::{Value, duration::Duration, identity::IdentityId};

const SEALED: u64 = 19;
const INSERTED: u64 = 25;

fn series_db(series: &str) -> TestDb {
	// The clock must stay frozen so only the key rule seals, otherwise the open bucket's rows seal too.
	let config = StorageConfig {
		series_tick_interval: Duration::from_milliseconds(50).unwrap(),
		series_bucket_width: 10,
		series_seal_delay: Duration::from_milliseconds(500).unwrap(),
		materialize: true,
		..StorageConfig::default()
	};
	let db = TestDb::from(
		db_embedded::memory()
			.with_storage_config(config)
			.with_runtime_config(
				RuntimeConfig::default().clock(Clock::Mock(MockClock::new(1_700_000_000_000_000_000))),
			)
			.build()
			.expect("build"),
	);
	db.admin("CREATE NAMESPACE test");
	db.admin("CREATE ENUM test::status { Active, Inactive }");
	db.admin(series);
	db
}

fn plain_db(keys: impl IntoIterator<Item = u64>) -> TestDb {
	let db = series_db("CREATE SERIES test::s { k: uint64, value: float64 } WITH { key: k }");
	let rows: Vec<String> = keys.into_iter().map(|k| format!("{{ k: {k}, value: {k}.5 }}")).collect();
	db.command(&format!("INSERT test::s [{}]", rows.join(", ")));
	db
}

fn await_sealed(db: &TestDb, want: u64) {
	poll_until(|| (sealed_rows(db) == want).then_some(()), Duration::from_seconds(5).unwrap().to_std())
		.unwrap_or_else(|| panic!("test::s never sealed {want} rows, blocks hold {}", sealed_rows(db)));
}

fn sealed_rows(db: &TestDb) -> u64 {
	let engine = db.engine();
	let catalog = engine.catalog();
	let mut txn = engine.begin_query(IdentityId::system()).expect("begin query");
	let mut tx = Transaction::Query(&mut txn);
	let namespace = catalog.find_namespace_by_name(&mut tx, "test").expect("find namespace").expect("namespace");
	let series = catalog.find_series_by_name(&mut tx, namespace.id(), "s").expect("find series").expect("series");
	catalog.list_column_blocks_for_series(&mut tx, series.id)
		.expect("list series blocks")
		.iter()
		.map(|block| block.row_count)
		.sum()
}

fn rows(db: &TestDb) -> Vec<(u64, Value)> {
	db.query("from test::s")
		.iter()
		.flat_map(|frame| {
			let keys = row_values(&frame.layout, &frame.rows, "k");
			keys.into_iter().zip(row_values(&frame.layout, &frame.rows, "value")).collect::<Vec<_>>()
		})
		.map(|(key, value)| match key {
			Value::Uint64(k) => (k, value),
			other => panic!("k holds {other:?}"),
		})
		.collect()
}

fn inserted(keys: impl DoubleEndedIterator<Item = u64>) -> Vec<(u64, Value)> {
	keys.rev().map(|k| (k, Value::float64(k as f64 + 0.5))).collect()
}

fn assert_refused(db: &TestDb, rql: &str) {
	let before = rows(db);
	let refused = db.try_command(rql);
	assert_eq!(refused.map(|_| ()).map_err(|e| e.code.clone()), Err("SERIES_004".to_string()), "{rql}");
	assert_eq!(rows(db), before, "{rql}: a refused command changed the series rows");
}

#[test]
fn a_delete_matching_sealed_and_live_rows_changes_nothing() {
	// One sealed match must refuse the whole delete, otherwise the live matches vanish and the sealed one stays.
	let db = plain_db(1..=INSERTED);
	await_sealed(&db, SEALED);
	assert_eq!(rows(&db), inserted(1..=INSERTED));

	assert_refused(&db, "DELETE test::s FILTER { k >= 19 }");

	assert_eq!(sealed_rows(&db), SEALED);
}

#[test]
fn an_update_matching_sealed_and_live_rows_changes_nothing() {
	// One sealed match must refuse the whole update, otherwise the live matches change and the sealed one does not.
	let db = plain_db(1..=INSERTED);
	await_sealed(&db, SEALED);
	assert_eq!(rows(&db), inserted(1..=INSERTED));

	assert_refused(&db, "UPDATE test::s { value: 0.0 } FILTER { k >= 19 }");

	assert_eq!(sealed_rows(&db), SEALED);
}

#[test]
fn a_delete_whose_filter_rejects_every_sealed_row_succeeds() {
	// The key range reaches sealed rows but the value filter rejects them, so a refusal must never come first.
	let db = plain_db(1..=INSERTED);
	await_sealed(&db, SEALED);

	db.command("DELETE test::s FILTER { k >= 5 and value > 20.0 }");

	assert_eq!(rows(&db), inserted(1..=SEALED));
}

#[test]
fn a_late_row_in_a_sealed_key_range_can_be_deleted() {
	// Insert and delete must share one command, otherwise a tick can seal the late row before the delete.
	let db = plain_db((1..=INSERTED).filter(|k| *k != 5));
	await_sealed(&db, SEALED - 1);

	db.command("INSERT test::s [{ k: 5, value: 5.5 }]; DELETE test::s FILTER { k == 5 }");

	assert_eq!(rows(&db), inserted((1..=INSERTED).filter(|k| *k != 5)));
}

#[test]
fn partitioned_and_tagged_series_refuse_only_their_sealed_rows() {
	// A wrong address also misses the row store, so only the live rows prove the partition and tag are in it.
	for (series, extra) in [
		(
			"CREATE SERIES test::s { k: uint64, region: utf8, value: float64 } WITH { key: k, partition: { by: { region } } }",
			"region: 'us'",
		),
		("CREATE SERIES test::s { k: uint64, value: float64 } WITH { key: k, tag: test::status }", "tag: 1"),
	] {
		let db = series_db(series);
		let values: Vec<String> =
			(1..=INSERTED).map(|k| format!("{{ k: {k}, value: {k}.5, {extra} }}")).collect();
		db.command(&format!("INSERT test::s [{}]", values.join(", ")));
		await_sealed(&db, SEALED);

		assert_refused(&db, "DELETE test::s FILTER { k == 5 }");
		assert_refused(&db, "UPDATE test::s { value: 0.0 } FILTER { k == 5 }");
		db.command("DELETE test::s FILTER { k == 25 }");
		db.command("UPDATE test::s { value: 0.0 } FILTER { k == 24 }");

		let mut want = inserted(1..=24);
		want[0].1 = Value::float64(0.0);
		assert_eq!(rows(&db), want, "{series}");
	}
}
