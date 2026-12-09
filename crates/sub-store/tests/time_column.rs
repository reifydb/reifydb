// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![cfg(feature = "column")]

use std::{collections::BTreeSet, sync::Arc};

use reifydb::{
	embedded as db_embedded,
	testing::db::{TestDb, poll_until},
};
use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_store_column::{
	block::BlockData, device::BlockFileKey, reader::BlockReader,
	store::ColumnStore,
};
use reifydb_sub_store::{
	subsystem::{StorageConfig, StorageSubsystem},
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::value::{
	Value,
	datetime::DateTime,
	duration::Duration,
	identity::IdentityId,
	system_columns::SystemColumn,
};

enum Object {
	Series,
}

fn db() -> TestDb {
	let config = StorageConfig {
		series_tick_interval: Duration::from_milliseconds(50).unwrap(),
		series_bucket_width: 5,
		series_seal_delay: Duration::from_milliseconds(0).unwrap(),
		materialize: true,
		..StorageConfig::default()
	};
	let db = TestDb::from(db_embedded::memory().with_storage_config(config).build().expect("build"));
	db.admin("CREATE NAMESPACE test");
	db
}

fn at(second: u64) -> DateTime {
	DateTime::from_ymd_hms(2020, 1, 1, 0, 0, second as u32).unwrap()
}

fn owned_blocks(db: &TestDb, store: &ColumnStore, object: &Object, name: &str) -> Vec<Arc<BlockData>> {
	let engine = db.engine();
	let catalog = engine.catalog();
	let mut txn = engine.begin_query(IdentityId::system()).expect("begin query");
	let mut tx = Transaction::Query(&mut txn);
	let namespace = catalog.find_namespace_by_name(&mut tx, "test").expect("find namespace").expect("namespace");
	let owned = match object {
		Object::Series => {
			let series = catalog
				.find_series_by_name(&mut tx, namespace.id(), name)
				.expect("find series")
				.expect("series");
			catalog.list_column_blocks_for_series(&mut tx, series.id).expect("list series blocks")
		}
	};
	owned.into_iter()
		.map(|block| {
			Arc::new(
				store.open(&BlockFileKey::of(&block))
					.expect("open block")
					.expect("a cataloged block must have a block file")
					.read(None)
					.expect("read block"),
			)
		})
		.collect()
}

fn schema_names(data: &BlockData) -> Vec<&str> {
	data.schema.iter().map(|(n, _, _)| n.as_str()).collect()
}

fn cell(layout: &RowLayout, row: &Row, name: &str) -> Value {
	row.overlay()[layout.position(name).unwrap_or_else(|| panic!("{name} column"))].clone()
}

fn datetime_at(layout: &RowLayout, row: &Row, name: &str) -> DateTime {
	match cell(layout, row, name) {
		Value::DateTime(v) => v,
		other => panic!("expected DateTime in {name}, got {other:?}"),
	}
}

#[test]
fn a_timed_series_block_carries_time_and_a_timeless_one_does_not() {
	// The series schema is built on a separate path, so without this pin it can regress while tables stay green.
	let mut db = db();
	db.admin(
		"CREATE SERIES test::timed { k: uint64, at: datetime, value: float64 } WITH { key: k, time: event(at) }",
	);
	db.admin("CREATE SERIES test::timeless { k: uint64, at: datetime, value: float64 } WITH { key: k }");
	let rows: Vec<String> =
		(0u64..=11).map(|k| format!("{{k: {k}, at: @2020-01-01T00:00:{k:02}Z, value: {k}.0}}")).collect();
	for series in ["timed", "timeless"] {
		db.command(&format!("INSERT test::{series} [{}]", rows.join(", ")));
	}

	let storage = db.subsystem::<StorageSubsystem>().expect("StorageSubsystem registered");
	let store = storage.block_store().clone();
	let timeout = Duration::from_seconds(5).unwrap().to_std();

	for (name, timed) in [("timed", true), ("timeless", false)] {
		let blocks = poll_until(
			|| {
				let blocks = owned_blocks(&db, &store, &Object::Series, name);
				(blocks.len() >= 2).then_some(blocks)
			},
			timeout,
		)
		.unwrap_or_else(|| panic!("two buckets of test::{name} did not materialize within 5 seconds"));

		let expected_schema: &[&str] = if timed {
			&["k", "at", "value", "#rownum", "#created_at", "#updated_at", "#time", "#commit_version"]
		} else {
			&["k", "at", "value", "#rownum", "#created_at", "#updated_at", "#commit_version"]
		};
		let mut keys = BTreeSet::new();
		for data in blocks {
			assert_eq!(schema_names(&data), expected_schema, "test::{name}");
			assert!(!data.is_empty(), "test::{name}: a closed bucket must hold rows");

			let len = data.len();
			let layout = data.layout().expect("block layout");
			let mut reader = BlockReader::new(data, 100, store.session().clone());
			let batch = reader.next().expect("batch present").expect("read batch");
			assert!(reader.next().is_none(), "reader should yield a single batch per bucket");
			assert_eq!(batch.len(), len);

			let time_name = SystemColumn::Time.name();
			if timed {
				assert_eq!(
					batch.iter().map(|row| datetime_at(&layout, row, time_name)).count(),
					len,
					"test::{name} must read back one #time per row"
				);
			} else {
				assert!(
					layout.position(time_name).is_none(),
					"test::{name} must read back with no #time, not a filled one"
				);
			}
			for (index, row) in batch.iter().enumerate() {
				let k = match cell(&layout, row, "k") {
					Value::Uint64(v) => v,
					other => panic!("row {index}: expected Uint64, got {other:?}"),
				};
				assert_eq!(datetime_at(&layout, row, "at"), at(k), "row {index}: populator value");
				if timed {
					assert_eq!(
						datetime_at(&layout, row, time_name),
						at(k),
						"row {index}: #time must be the event time of its row"
					);
				}
				assert!(keys.insert(k), "duplicate key {k} across buckets of test::{name}");
			}
		}
		for k in 0u64..=9 {
			assert!(
				keys.contains(&k),
				"test::{name}: key {k} from closed buckets [0,5) and [5,10) is missing"
			);
		}
	}

	db.stop();
}
