// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![cfg(all(feature = "column", reifydb_target = "host"))]

use std::sync::Arc;

use reifydb::{
	embedded as db_embedded,
	testing::db::{TestDb, poll_until},
};
use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_core::interface::catalog::column_block::ColumnBlock;
use reifydb_store_column::{block::BlockData, device::BlockFileKey, reader::BlockReader, store::ColumnStore};
use reifydb_sub_store::subsystem::{StorageConfig, StorageSubsystem};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{Value, duration::Duration, identity::IdentityId},
};

fn series_blocks(db: &TestDb, store: &ColumnStore, name: &str) -> Vec<(ColumnBlock, Arc<BlockData>)> {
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
			let data = Arc::new(
				store.open(&BlockFileKey::of(&block))
					.expect("open block")
					.expect("a cataloged block must have a block file")
					.read(None)
					.expect("read block"),
			);
			(block, data)
		})
		.collect()
}

#[test]
fn materialized_columns_persist_to_disk_and_reload_after_restart() {
	// Two opens of one column dir simulate a restart: the first writes blocks, a fresh store reads them back.
	let column_dir = tempfile::tempdir().expect("create column dir");

	let block = {
		let storage_config = StorageConfig {
			series_tick_interval: Duration::from_milliseconds(50).unwrap(),
			series_seal_delay: Duration::from_milliseconds(0).unwrap(),
			materialize: true,
			..StorageConfig::default()
		};
		let store = ColumnStore::host(column_dir.path().to_path_buf()).expect("open column dir");

		let mut db = TestDb::from(
			db_embedded::memory()
				.with_storage_config(storage_config)
				.with_column_store(store)
				.build()
				.expect("build"),
		);

		db.admin("CREATE NAMESPACE test");
		db.admin("CREATE SERIES test::s { k: uint64, id: int32, name: utf8 } WITH { key: k }");
		db.command(
			"INSERT test::s [{k: 1, id: 1, name: \"alpha\"}, {k: 2, id: 2, name: \"bravo\"}, {k: 3, id: 3, name: \"charlie\"}]",
		);

		let storage = db.subsystem::<StorageSubsystem>().expect("StorageSubsystem registered");
		let block_store = storage.block_store().clone();

		let (block, _) = poll_until(
			|| series_blocks(&db, &block_store, "s").into_iter().find(|(_, b)| b.len() == 3),
			Duration::from_seconds(5).unwrap().to_std(),
		)
		.expect("a 3-row block did not materialize within 5 seconds");

		db.stop();
		block
	};

	// The reload runs with no database and no re-materialization, so only disk state can satisfy it.
	let reloaded = ColumnStore::host(column_dir.path().to_path_buf()).expect("reopen column dir");
	let data = Arc::new(
		reloaded.open(&BlockFileKey::of(&block))
			.expect("open block")
			.expect("reloaded block store must contain the 3-row block from disk")
			.read(None)
			.expect("read block"),
	);

	let layout = data.layout().expect("block layout");
	let mut reader = BlockReader::new(data, 100, reloaded.session().clone());
	let batch = reader.next().expect("batch present").expect("read batch");
	assert_eq!(batch.len(), 3);

	let id_col = block_column(&layout, &batch, "id").expect("id view").expect("id column");
	let name_col = block_column(&layout, &batch, "name").expect("name view").expect("name column");
	let mut rows: Vec<(i32, String)> = Vec::new();
	for i in 0..3 {
		let id = match id_col.get_value(i) {
			Value::Int32(v) => v,
			other => panic!("row {i}: expected Int32, got {other:?}"),
		};
		let name = match name_col.get_value(i) {
			Value::Utf8(s) => s,
			other => panic!("row {i}: expected Utf8, got {other:?}"),
		};
		rows.push((id, name));
	}
	rows.sort();
	assert_eq!(
		rows,
		vec![(1, "alpha".to_string()), (2, "bravo".to_string()), (3, "charlie".to_string())],
		"values must survive the disk round trip"
	);
}

struct BlockColumn(Vec<Value>);

impl BlockColumn {
	fn get_value(&self, index: usize) -> Value {
		self.0[index].clone()
	}
}

fn block_column(layout: &RowLayout, rows: &[Row], name: &str) -> Result<Option<BlockColumn>, ValueError> {
	Ok(layout
		.columns()
		.iter()
		.find(|column| column.name == name)
		.map(|column| BlockColumn(rows.iter().map(|row| row.value(column.slot)).collect())))
}
