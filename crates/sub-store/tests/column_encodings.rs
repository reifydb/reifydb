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

const ROWS: usize = 3;

const INSERT: &str = "INSERT test::s [{k: 1, id: 1, tag: \"same\", note: none},\
	 {k: 2, id: 2, tag: \"same\", note: none},\
	 {k: 3, id: 3, tag: \"same\", note: none}]";

fn encoding_of(data: &BlockData, name: &str) -> String {
	let (_, chunks) = data.column_by_name(name).unwrap_or_else(|| panic!("column {name} missing from block"));
	assert_eq!(
		chunks.chunks.len(),
		1,
		"{name} materialized as {} chunks, so a single-chunk encoding assertion would not describe the whole column",
		chunks.chunks.len()
	);
	chunks.chunks[0].encoding_id().to_string()
}

fn assert_encodings(data: &BlockData, stage: &str) -> Vec<String> {
	let tag = encoding_of(data, "tag");
	let note = encoding_of(data, "note");
	let id = encoding_of(data, "id");
	assert_eq!(tag, "vortex.constant", "{stage}: a column holding one repeated value must compress to constant");
	assert_eq!(note, "vortex.constant", "{stage}: a column holding only none must compress to a constant none");
	assert_ne!(id, "vortex.constant", "{stage}: a varying column must not be encoded blindly as constant");
	vec![tag, note, id]
}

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
fn constant_and_all_none_columns_keep_their_encoding_across_a_restart() {
	// A stage that silently canonicalizes still returns the right values, so every stage asserts its encodings.
	let column_dir = tempfile::tempdir().expect("create column dir");

	let (block, compressed) = {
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
		db.admin(
			"CREATE SERIES test::s { k: uint64, id: int32, tag: utf8, note: Option(utf8) } WITH { key: k }",
		);
		db.command(INSERT);

		let storage = db.subsystem::<StorageSubsystem>().expect("StorageSubsystem registered");
		let block_store = storage.block_store().clone();

		let (block, data) = poll_until(
			|| series_blocks(&db, &block_store, "s").into_iter().find(|(_, b)| b.len() == ROWS),
			Duration::from_seconds(5).unwrap().to_std(),
		)
		.expect("a 3-row block did not materialize within 5 seconds");

		let compressed = assert_encodings(&data, "after compression");

		db.stop();
		(block, compressed)
	};

	// A fresh tier can only answer from disk, so equal encodings prove persist wrote the encoded tree.
	let reloaded = ColumnStore::host(column_dir.path().to_path_buf()).expect("reopen column dir");
	let data = Arc::new(
		reloaded.open(&BlockFileKey::of(&block))
			.expect("open block")
			.expect("reloaded block store must contain the 3-row block from disk")
			.read(None)
			.expect("read block"),
	);

	let reloaded_encodings = assert_encodings(&data, "after reload");
	assert_eq!(reloaded_encodings, compressed, "persist must not re-encode or canonicalize any column");

	let layout = data.layout().expect("block layout");
	let mut reader = BlockReader::new(data, 100, reloaded.session().clone());
	let batch = reader.next().expect("batch present").expect("read batch");
	assert_eq!(batch.len(), ROWS);

	let ids = block_column(&layout, &batch, "id").expect("id view").expect("id column");
	let tags = block_column(&layout, &batch, "tag").expect("tag view").expect("tag column");
	let notes = block_column(&layout, &batch, "note").expect("note view").expect("note column");

	let mut seen: Vec<i32> = Vec::new();
	for i in 0..ROWS {
		match ids.get_value(i) {
			Value::Int32(v) => seen.push(v),
			other => panic!("row {i}: id expected Int32, got {other:?}"),
		}
		match tags.get_value(i) {
			Value::Utf8(s) => assert_eq!(s, "same", "row {i}: constant column decoded to the wrong value"),
			other => panic!("row {i}: tag expected Utf8, got {other:?}"),
		}
		assert!(
			matches!(notes.get_value(i), Value::None { .. }),
			"row {i}: an all-none column must decode back to none, never to a default value"
		);
	}
	seen.sort();
	assert_eq!(seen, vec![1, 2, 3], "the varying column must survive the round trip unchanged");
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
