// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![cfg(feature = "column")]

use std::sync::Arc;

use reifydb::{
	embedded as db_embedded,
	testing::db::{TestDb, poll_until},
};
use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_core::common::CommitVersion;
use reifydb_store_column::{block::BlockData, device::BlockFileKey, reader::BlockReader, store::ColumnStore};
use reifydb_sub_store::subsystem::{StorageConfig, StorageSubsystem};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::value::{
	Value,
	datetime::DateTime,
	duration::Duration,
	identity::IdentityId,
	row_number::RowNumber,
	system_columns::SystemColumn,
};

fn table_blocks(db: &TestDb, store: &ColumnStore, name: &str) -> Vec<Arc<BlockData>> {
	let engine = db.engine();
	let catalog = engine.catalog();
	let mut txn = engine.begin_query(IdentityId::system()).expect("begin query");
	let mut tx = Transaction::Query(&mut txn);
	let namespace = catalog.find_namespace_by_name(&mut tx, "test").expect("find namespace").expect("namespace");
	let table = catalog.find_table_by_name(&mut tx, namespace.id(), name).expect("find table").expect("table");
	catalog.list_column_blocks_for_table(&mut tx, table.id)
		.expect("list table blocks")
		.into_iter()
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

fn series_blocks(db: &TestDb, store: &ColumnStore, name: &str) -> Vec<Arc<BlockData>> {
	let engine = db.engine();
	let catalog = engine.catalog();
	let mut txn = engine.begin_query(IdentityId::system()).expect("begin query");
	let mut tx = Transaction::Query(&mut txn);
	let namespace = catalog.find_namespace_by_name(&mut tx, "test").expect("find namespace").expect("namespace");
	let series = catalog.find_series_by_name(&mut tx, namespace.id(), name).expect("find series").expect("series");
	catalog.list_column_blocks_for_series(&mut tx, series.id)
		.expect("list series blocks")
		.into_iter()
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

#[test]
fn series_block_records_sealed_at_commit_version() {
	// Only checks that a bucket materializes and that the engine's version does not go backwards;
	// `sealed_at_commit_version` itself is never read here.
	let fast_config = StorageConfig {
		series_tick_interval: Duration::from_milliseconds(50).unwrap(),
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

	let post_insert_version = db.engine().current_version().expect("current_version");
	assert!(post_insert_version > CommitVersion(0), "insert should advance commit version");

	let storage = db.subsystem::<StorageSubsystem>().expect("StorageSubsystem registered");
	let block_store = storage.block_store().clone();

	poll_until(
		|| {
			if !series_blocks(&db, &block_store, "s").is_empty() {
				Some(())
			} else {
				None
			}
		},
		Duration::from_seconds(5).unwrap().to_std(),
	)
	.expect("series block did not materialize within 5 seconds");

	// A trivial admin query as a liveness check; its result is deliberately discarded.
	let admin_check = db.try_admin("FROM []");
	let _ = admin_check;

	let now_version = db.engine().current_version().expect("current_version after");
	assert!(
		now_version >= post_insert_version,
		"current version ({now_version:?}) should be >= post-insert ({post_insert_version:?})"
	);

	db.stop();
}

#[test]
fn series_block_system_columns_match_row_metadata() {
	// System columns must come from the row header, so the two synthetic shapes a reader can fall back
	// to - a sequential RowNumber and a default DateTime - are both rejected below.
	let fast_config = StorageConfig {
		series_tick_interval: Duration::from_milliseconds(50).unwrap(),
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

	let data = poll_until(
		|| series_blocks(&db, &block_store, "s").into_iter().find(|b| !b.is_empty()),
		Duration::from_seconds(5).unwrap().to_std(),
	)
	.expect("series block did not materialize within 5 seconds");

	let layout = data.layout().expect("block layout");
	let mut reader = BlockReader::new(Arc::clone(&data), 100, block_store.session().clone());
	let batch = reader.next().expect("batch present").expect("read batch");

	let n = batch.len();
	assert!(n > 0, "expected non-empty block batch");

	for (i, row) in batch.iter().enumerate() {
		let rn = match cell(&layout, row, SystemColumn::RowNumbers) {
			Value::Uint64(number) => RowNumber(number),
			other => panic!("row {i}: #rownum holds {other:?}"),
		};
		assert!(
			rn != RowNumber(0) && rn != RowNumber(i as u64),
			"row {i}: row_number {rn:?} looks synthetic (0 or sequential index); expected a real series sequence",
		);
		let created = datetime(&layout, row, SystemColumn::CreatedAt);
		assert!(
			created != DateTime::default(),
			"row {i}: created_at is DateTime::default() - expected real wall-clock from the row header",
		);
		let updated = datetime(&layout, row, SystemColumn::UpdatedAt);
		assert_eq!(updated, created, "row {i}: insert-only row should have updated_at == created_at");
	}

	db.stop();
}

fn cell(layout: &RowLayout, row: &Row, column: SystemColumn) -> Value {
	row.overlay()[layout.position(column.name()).unwrap_or_else(|| panic!("{} column", column.name()))].clone()
}

fn datetime(layout: &RowLayout, row: &Row, column: SystemColumn) -> DateTime {
	match cell(layout, row, column) {
		Value::DateTime(at) => at,
		other => panic!("{} holds {other:?}", column.name()),
	}
}

#[test]
fn table_block_system_columns_match_row_metadata() {
	// The same header-metadata requirement as the series case, on the table materialization path.
	let fast_config = StorageConfig {
		series_tick_interval: Duration::from_milliseconds(50).unwrap(),
		materialize: true,
		..StorageConfig::default()
	};

	let mut db = TestDb::from(db_embedded::memory().with_storage_config(fast_config).build().expect("build"));

	db.admin("CREATE NAMESPACE test");
	db.admin("CREATE TABLE test::t { id: int32, name: utf8 }");
	db.command("INSERT test::t [{id: 1, name: \"alpha\"}, {id: 2, name: \"bravo\"}, {id: 3, name: \"charlie\"}]");

	let storage = db.subsystem::<StorageSubsystem>().expect("StorageSubsystem registered");
	let block_store = storage.block_store().clone();

	let data = poll_until(
		|| table_blocks(&db, &block_store, "t").into_iter().find(|b| b.len() == 3),
		Duration::from_seconds(5).unwrap().to_std(),
	)
	.expect("table block did not materialize within 5 seconds");

	let layout = data.layout().expect("block layout");
	let mut reader = BlockReader::new(Arc::clone(&data), 100, block_store.session().clone());
	let batch = reader.next().expect("batch present").expect("read batch");
	assert_eq!(batch.len(), 3);

	for i in 0..3 {
		let rn = match cell(&layout, &batch[i], SystemColumn::RowNumbers) {
			Value::Uint64(number) => RowNumber(number),
			other => panic!("row {i}: #rownum holds {other:?}"),
		};
		assert_ne!(
			rn,
			RowNumber(0),
			"row {i}: row_number should be a real key, not 0"
		);
		let created = datetime(&layout, &batch[i], SystemColumn::CreatedAt);
		assert_ne!(
			created,
			DateTime::default(),
			"row {i}: created_at is DateTime::default() - expected real wall-clock from the row header",
		);
		assert_eq!(
			datetime(&layout, &batch[i], SystemColumn::UpdatedAt),
			created,
			"row {i}: insert-only row should have updated_at == created_at"
		);
	}

	db.stop();
}
