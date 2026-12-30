// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![cfg(feature = "column")]

use reifydb_model::interface::catalog::column_block::{ColumnBlock, ColumnBlockSource};
use reifydb_sub_store::subsystem::StorageConfig;
use reifydb_testing::{db::TestDb, prelude::*};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::value::{datetime::DateTime, duration::Duration, identity::IdentityId};

fn sealing_db() -> TestDb {
	// Width 5 over keys 0..=11 closes [0,5) and [5,10) once key 11 lands, so exactly two blocks seal.
	let config = StorageConfig {
		series_tick_interval: Duration::from_milliseconds(50).unwrap(),
		series_bucket_width: 5,
		series_seal_delay: Duration::from_milliseconds(0).unwrap(),
		materialize: true,
		..StorageConfig::default()
	};
	let db = TestDb::builder().running_clock().with_storage_config(config).memory();
	db.admin("CREATE NAMESPACE test");
	db
}

fn sealed_blocks(db: &TestDb) -> Vec<ColumnBlock> {
	let mut blocks = db
		.poll_until_advancing(
			|| {
				let engine = db.engine();
				let catalog = engine.catalog();
				let mut txn = engine.begin_query(IdentityId::system()).expect("begin query");
				let mut tx = Transaction::Query(&mut txn);
				let namespace = catalog
					.find_namespace_by_name(&mut tx, "test")
					.expect("find namespace")
					.expect("namespace test");
				let series = catalog
					.find_series_by_name(&mut tx, namespace.id(), "s")
					.expect("find series")
					.expect("series test::s");
				let blocks = catalog
					.list_column_blocks_for_series(&mut tx, series.id)
					.expect("list series blocks");
				(blocks.len() >= 2).then_some(blocks)
			},
			Duration::from_seconds(5).unwrap().to_std(),
		)
		.expect("two series buckets did not seal within 5 seconds");
	blocks.sort_by_key(|block| {
		let ColumnBlockSource::Series {
			start,
			..
		} = block.source.clone();
		start
	});
	blocks
}

#[test]
fn a_sealed_block_records_the_newest_time_not_the_newest_write() {
	// Event time is far in the past while the write is now, so reading the write stamp would date the block today.
	let db = sealing_db();
	db.admin("CREATE SERIES test::s { k: uint64, ts: datetime, v: float64 } WITH { key: k, time: event(ts) }");
	let rows: Vec<String> = (0..=11u64)
		.map(|k| format!("{{k: {k}, ts: datetime::from_epoch_millis({}), v: 1.0}}", k * 1_000))
		.collect();
	db.command(&format!("INSERT test::s [{}]", rows.join(", ")));

	let newest: Vec<DateTime> = sealed_blocks(&db).iter().take(2).map(|block| block.newest_time).collect();

	assert_eq!(newest, vec![DateTime::from_millis(4_000), DateTime::from_millis(9_000)]);
}

#[test]
fn a_series_with_no_time_clause_still_seals() {
	// The processing default must put #time in the seal layout, otherwise every seal fails on a missing column.
	let db = sealing_db();
	db.admin("CREATE SERIES test::s { k: uint64, v: float64 } WITH { key: k }");
	let rows: Vec<String> = (0..=11u64).map(|k| format!("{{k: {k}, v: 1.0}}")).collect();
	db.command(&format!("INSERT test::s [{}]", rows.join(", ")));

	let blocks = sealed_blocks(&db);

	assert!(
		blocks.iter().all(|block| block.newest_time > DateTime::default()),
		"a processing block carries its arrival time, got {:?}",
		blocks.iter().map(|block| block.newest_time).collect::<Vec<_>>()
	);
}
