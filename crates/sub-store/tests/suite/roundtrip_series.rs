// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![cfg(feature = "column")]

use std::{collections::BTreeSet, sync::Arc};

use reifydb::{
	embedded as db_embedded,
	testing::db::{TestDb, poll_until},
};
use reifydb_store_column::{device::BlockFileKey, reader::BlockReader};
use reifydb_sub_store::subsystem::{StorageConfig, StorageSubsystem};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::value::{Value, duration::Duration, identity::IdentityId, system_columns::column_view};

#[test]
fn series_materialization_populates_block_store() {
	// An integer-keyed bucket closes once newest_key reaches its end, so writing past a boundary is
	// what makes prior buckets materialize on the next tick.
	let fast_config = StorageConfig {
		table_tick_interval: Duration::from_milliseconds(50).unwrap(),
		series_tick_interval: Duration::from_milliseconds(50).unwrap(),
		// Width 5 over keys 0..=11 gives [0,5), [5,10), [10,15); newest_key 11 closes the first two.
		series_bucket_width: 5,
		series_seal_delay: Duration::from_milliseconds(0).unwrap(),
		materialize: true,
		..StorageConfig::default()
	};

	let mut db = TestDb::from(db_embedded::memory().with_storage_config(fast_config).build().expect("build"));

	db.admin("CREATE NAMESPACE test");
	db.admin("CREATE SERIES test::s { k: uint64, value: float64 } WITH { key: k }");

	db.command(
		"INSERT test::s [\
		  {k: 0, value: 0.0}, {k: 1, value: 1.0}, {k: 2, value: 2.0}, {k: 3, value: 3.0}, {k: 4, value: 4.0},\
		  {k: 5, value: 5.0}, {k: 6, value: 6.0}, {k: 7, value: 7.0}, {k: 8, value: 8.0}, {k: 9, value: 9.0},\
		  {k: 10, value: 10.0}, {k: 11, value: 11.0}\
		 ]",
	);

	let storage = db.subsystem::<StorageSubsystem>().expect("StorageSubsystem registered");
	let block_store = storage.block_store().clone();

	let blocks = poll_until(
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
			let entries: Vec<_> = catalog
				.list_column_blocks_for_series(&mut tx, series.id)
				.expect("list series blocks")
				.into_iter()
				.map(|block| {
					let data = Arc::new(
						block_store
							.open(&BlockFileKey::of(&block))
							.expect("open block")
							.expect("a cataloged block must have a block file")
							.read(None)
							.expect("read block"),
					);
					(block.id, data)
				})
				.collect();
			if entries.len() >= 2 {
				Some(entries)
			} else {
				None
			}
		},
		Duration::from_seconds(5).unwrap().to_std(),
	)
	.expect("at least two series buckets did not materialize within 5 seconds");

	assert!(blocks.len() >= 2, "expected >= 2 blocks for closed buckets, got {}", blocks.len());

	let mut all_keys: BTreeSet<u64> = BTreeSet::new();
	for (_id, data) in &blocks {
		assert!(!data.is_empty());

		let schema_names: Vec<&str> = data.schema.iter().map(|(n, _, _)| n.as_str()).collect();
		assert_eq!(
			schema_names,
			vec!["k", "value", "#rownum", "#created_at", "#updated_at", "#commit_version"]
		);

		let mut reader = BlockReader::new(Arc::clone(data), 100, block_store.session().clone());
		let batch = reader.next().expect("batch present").expect("read batch");
		assert!(reader.next().is_none(), "reader should yield a single batch per bucket");
		assert_eq!(batch.num_rows(), data.len());

		let k_col = column_view(&batch, "k").expect("k view").expect("k column");
		let v_col = column_view(&batch, "value").expect("value view").expect("value column");

		for i in 0..data.len() {
			let k = match k_col.get_value(i) {
				Value::Uint64(v) => v,
				other => panic!("row {i}: expected Uint64, got {other:?}"),
			};
			let v = match v_col.get_value(i) {
				Value::Float64(v) => f64::from(v),
				other => panic!("row {i}: expected Float64, got {other:?}"),
			};
			assert_eq!(v, k as f64, "value should equal key for k={k}");
			assert!(all_keys.insert(k), "duplicate key {k} across blocks");
		}
	}

	for k in 0u64..=9 {
		assert!(all_keys.contains(&k), "expected key {k} from closed buckets [0,5) and [5,10)");
	}

	db.stop();
}
