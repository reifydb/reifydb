// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![cfg(feature = "column")]

use std::{collections::BTreeSet, sync::Arc};

use arrow_array::RecordBatch;
use reifydb::{
	embedded as db_embedded,
	testing::db::{TestDb, poll_until},
};
use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_core::{
	common::{CommitVersion, TimeSource},
	value::{batch, column::factory},
};
use reifydb_store_column::{
	block::BlockData, device::BlockFileKey, reader::BlockReader,
	store::ColumnStore,
};
use reifydb_sub_store::{
	column::actor::batches::{arrow_columns_from_batches, system_column_schema},
	subsystem::{StorageConfig, StorageSubsystem},
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::value::{
	Value,
	datetime::DateTime,
	duration::Duration,
	identity::IdentityId,
	system_columns::{SystemColumn, with_system_column},
	value_type::ValueType,
};

enum Object {
	Table,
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
		Object::Table => {
			let table = catalog
				.find_table_by_name(&mut tx, namespace.id(), name)
				.expect("find table")
				.expect("table");
			catalog.list_column_blocks_for_table(&mut tx, table.id).expect("list table blocks")
		}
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

fn time(layout: &RowLayout, rows: &[Row]) -> Vec<DateTime> {
	let time_name = SystemColumn::Time.name();
	match layout.position(time_name) {
		None => Vec::new(),
		Some(_) => rows.iter().map(|row| datetime_at(layout, row, time_name)).collect(),
	}
}

#[test]
fn a_timed_table_block_carries_time_and_a_timeless_one_does_not() {
	// A timeless block given #time holds a zero-row column; a timed block without it loses the declared clock.
	let mut db = db();
	db.admin("CREATE TABLE test::timed { id: int32, at: datetime } WITH { time: event(at) }");
	db.admin("CREATE TABLE test::timeless { id: int32, at: datetime }");
	for table in ["timed", "timeless"] {
		db.command(&format!(
			"INSERT test::{table} [{{id: 1, at: @2020-01-01T00:00:01Z}}, {{id: 2, at: @2020-01-01T00:00:02Z}}, \
			 {{id: 3, at: @2020-01-01T00:00:03Z}}]"
		));
	}

	let storage = db.subsystem::<StorageSubsystem>().expect("StorageSubsystem registered");
	let store = storage.block_store().clone();
	let timeout = Duration::from_seconds(5).unwrap().to_std();

	for (name, timed) in [("timed", true), ("timeless", false)] {
		let blocks = poll_until(
			|| {
				let blocks = owned_blocks(&db, &store, &Object::Table, name);
				blocks.iter().any(|b| b.len() == 3).then_some(blocks)
			},
			timeout,
		)
		.unwrap_or_else(|| panic!("a 3-row block of test::{name} did not materialize within 5 seconds"));

		let expected_schema: &[&str] = if timed {
			&["id", "at", "#rownum", "#created_at", "#updated_at", "#time", "#commit_version"]
		} else {
			&["id", "at", "#rownum", "#created_at", "#updated_at", "#commit_version"]
		};
		for data in &blocks {
			assert_eq!(schema_names(data), expected_schema, "test::{name}");
		}

		let data = blocks.into_iter().find(|b| b.len() == 3).expect("3-row block");
		let layout = data.layout().expect("block layout");
		let mut reader = BlockReader::new(data, 100, store.session().clone());
		let batch = reader.next().expect("batch present").expect("read batch");
		assert!(reader.next().is_none(), "reader should yield a single batch for 3 rows");
		assert_eq!(batch.len(), 3);

		if !timed {
			assert!(
				time(&layout, &batch).is_empty(),
				"test::{name} must read back with no #time, not a filled one"
			);
			continue;
		}
		assert_eq!(time(&layout, &batch).len(), 3, "test::{name} must read back one #time per row");
		let mut ids = BTreeSet::new();
		for row in 0..3 {
			let id = match cell(&layout, &batch[row], "id") {
				Value::Int32(v) => v,
				other => panic!("row {row}: expected Int32, got {other:?}"),
			};
			assert_eq!(datetime_at(&layout, &batch[row], "at"), at(id as u64), "row {row}: populator value");
			assert_eq!(
				time(&layout, &batch)[row],
				at(id as u64),
				"row {row}: #time must be the event time of its own row"
			);
			ids.insert(id);
		}
		assert_eq!(ids, BTreeSet::from([1, 2, 3]));
	}

	db.stop();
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

fn stamped(created: DateTime, timed: bool) -> RecordBatch {
	let columns = batch::batch(vec![factory::int32("id", [1, 2])]).expect("id batch");
	let columns = with_system_column(columns, SystemColumn::RowNumbers, factory::uint64("#rownum", [1u64, 2]).1)
		.expect("#rownum");
	let columns =
		with_system_column(columns, SystemColumn::CreatedAt, factory::datetime("#created_at", [created; 2]).1)
			.expect("#created_at");
	let columns =
		with_system_column(columns, SystemColumn::UpdatedAt, factory::datetime("#updated_at", [created; 2]).1)
			.expect("#updated_at");
	if !timed {
		return columns;
	}
	with_system_column(columns, SystemColumn::Time, factory::datetime("#time", [created; 2]).1).expect("#time")
}

#[test]
fn a_timed_block_refuses_a_batch_without_time() {
	// Writing it would pair a zero-row #time with full columns, silently in builds without assertions.
	let created = DateTime::from_ymd_hms(2020, 1, 1, 0, 0, 0).unwrap();
	let batch = stamped(created, false);
	let mut schema = vec![("id".to_string(), ValueType::Int32)];
	schema.extend(system_column_schema(&TimeSource::Processing, false));

	let err = arrow_columns_from_batches(&schema, &[batch], CommitVersion(1))
		.err()
		.expect("a timed block must not be built from a batch with no #time");

	assert_eq!(err.diagnostic().code, "SCOL_004");
}

#[test]
fn a_timeless_block_refuses_a_batch_that_carries_time() {
	// Dropping the stamps would hide that the rows and the object's time declaration disagree.
	let created = DateTime::from_ymd_hms(2020, 1, 1, 0, 0, 0).unwrap();
	let batch = stamped(created, true);
	let mut schema = vec![("id".to_string(), ValueType::Int32)];
	schema.extend(system_column_schema(&TimeSource::None, false));

	let err = arrow_columns_from_batches(&schema, &[batch], CommitVersion(1))
		.err()
		.expect("a timeless block must not be built from a batch that carries #time");

	assert_eq!(err.diagnostic().code, "SCOL_004");
}
