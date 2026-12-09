// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![cfg(feature = "column")]

use std::{collections::BTreeMap, sync::Arc};

use reifydb::{
	embedded as db_embedded,
	testing::db::{TestDb, poll_until},
};
use reifydb_store_column::{block::BlockData, device::BlockFileKey, reader::BlockReader, store::ColumnStore};
use reifydb_sub_store::subsystem::{StorageConfig, StorageSubsystem};
use reifydb_transaction::transaction::Transaction;
use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_value::{
	error::ValueError,
	value::{Value, duration::Duration, identity::IdentityId},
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

#[test]
fn table_materialization_populates_block_store() {
	let fast_config = StorageConfig {
		series_tick_interval: Duration::from_milliseconds(50).unwrap(),
		materialize: true,
		..StorageConfig::default()
	};

	let mut db = TestDb::from(db_embedded::memory().with_storage_config(fast_config).build().expect("build"));

	db.admin("CREATE NAMESPACE test");
	db.admin("CREATE TABLE test::t { id: int32, name: utf8, score: float64 }");
	db.command(
		"INSERT test::t [{id: 1, name: \"alpha\", score: 1.5},\
		 {id: 2, name: \"bravo\", score: 2.5},\
		 {id: 3, name: \"charlie\", score: 3.5}]",
	);

	let storage = db.subsystem::<StorageSubsystem>().expect("StorageSubsystem registered");
	let block_store = storage.block_store().clone();

	let data = poll_until(
		|| table_blocks(&db, &block_store, "t").into_iter().find(|b| b.len() == 3),
		Duration::from_seconds(5).unwrap().to_std(),
	)
	.expect("block with 3 rows did not appear in block_store within 5 seconds");

	let schema_names: Vec<&str> = data.schema.iter().map(|(n, _, _)| n.as_str()).collect();
	assert_eq!(
		schema_names,
		vec!["id", "name", "score", "#rownum", "#created_at", "#updated_at", "#commit_version"]
	);

	let layout = data.layout().expect("block layout");
	let mut reader = BlockReader::new(data, 100, block_store.session().clone());
	let batch = reader.next().expect("batch present").expect("read batch");
	assert!(reader.next().is_none(), "reader should yield a single batch for 3 rows");
	assert_eq!(batch.len(), 3);

	let id_col = block_column(&layout, &batch, "id").expect("id view").expect("id column");
	let name_col = block_column(&layout, &batch, "name").expect("name view").expect("name column");
	let score_col = block_column(&layout, &batch, "score").expect("score view").expect("score column");

	let mut actual: BTreeMap<i32, (String, f64)> = BTreeMap::new();
	for i in 0..3 {
		let id = match id_col.get_value(i) {
			Value::Int32(v) => v,
			other => panic!("row {i}: expected Int32, got {other:?}"),
		};
		let name = match name_col.get_value(i) {
			Value::Utf8(s) => s,
			other => panic!("row {i}: expected Utf8, got {other:?}"),
		};
		let score = match score_col.get_value(i) {
			Value::Float64(v) => f64::from(v),
			other => panic!("row {i}: expected Float64, got {other:?}"),
		};
		actual.insert(id, (name, score));
	}
	let expected: BTreeMap<i32, (String, f64)> = BTreeMap::from([
		(1, ("alpha".to_string(), 1.5)),
		(2, ("bravo".to_string(), 2.5)),
		(3, ("charlie".to_string(), 3.5)),
	]);
	assert_eq!(actual, expected);

	db.stop();
}

struct BlockColumn(Vec<Value>);

impl BlockColumn {
	fn get_value(&self, index: usize) -> Value {
		self.0[index].clone()
	}
}

fn block_column(layout: &RowLayout, rows: &[Row], name: &str) -> Result<Option<BlockColumn>, ValueError> {
	Ok(layout.columns().iter().find(|column| column.name == name).map(|column| {
		BlockColumn(rows.iter().map(|row| row.value(column.slot)).collect())
	}))
}
