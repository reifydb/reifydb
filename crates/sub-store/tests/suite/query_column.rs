// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![cfg(feature = "column")]

use reifydb::{
	Clock, Frame, MockClock, RuntimeConfig, embedded as db_embedded,
	testing::db::{TestDb, poll_until},
};
use reifydb_core::{execution::ExecutionResult, interface::catalog::column_block::ColumnBlock};
use reifydb_sub_store::subsystem::StorageConfig;
use reifydb_testing_flow::rows::row_values;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	params::Params,
	value::{Value, duration::Duration, identity::IdentityId, system_columns::SystemColumn},
};

const SERIES_BUCKET_WIDTH: u64 = 10;
const SERIES_SEAL_DELAY_MS: i64 = 500;
const MOCK_EPOCH_NANOS: u64 = 1_700_000_000_000_000_000;

fn query(db: &TestDb, rql: &str) -> ExecutionResult {
	db.engine().query_as(IdentityId::root(), rql, Params::None)
}

fn row_count(result: &ExecutionResult) -> usize {
	result.frames.iter().map(|f| f.row_count()).sum()
}

fn series_blocks(db: &TestDb, name: &str) -> Vec<ColumnBlock> {
	let engine = db.engine();
	let catalog = engine.catalog();
	let mut txn = engine.begin_query(IdentityId::system()).expect("begin query");
	let mut tx = Transaction::Query(&mut txn);
	let namespace = catalog.find_namespace_by_name(&mut tx, "test").expect("find namespace").expect("namespace");
	let series = catalog.find_series_by_name(&mut tx, namespace.id(), name).expect("find series").expect("series");
	catalog.list_column_blocks_for_series(&mut tx, series.id).expect("list series blocks")
}

fn await_sealed_rows(db: &TestDb, name: &str, want: u64) -> Vec<ColumnBlock> {
	poll_until(
		|| {
			db.progress().store().expect("materialization registers a store trigger").run();
			let blocks = series_blocks(db, name);
			(blocks.iter().map(|block| block.row_count).sum::<u64>() == want).then_some(blocks)
		},
		Duration::from_seconds(5).unwrap().to_std(),
	)
	.unwrap_or_else(|| panic!("test::{name} never sealed {want} rows into blocks within 5 seconds"))
}

fn column_names(frame: &Frame) -> Vec<String> {
	frame.layout.user_columns().map(|column| column.name.clone()).collect()
}

fn has_rownum(frame: &Frame) -> bool {
	frame.layout.position(SystemColumn::RowNumbers.name()).is_some()
}

#[test]
fn an_inverted_series_key_range_answers_no_rows() {
	// Bounds that exclude each other must answer no rows, never abort the scan.
	let db = series_db();
	plain_series(&db);
	insert_keys(&db, "test::s", 1..=25);
	await_sealed_rows(&db, "s", 19);

	let inverted = query(&db, "from test::s filter { k > 15 and k < 2 }");
	let window = query(&db, "from test::s filter { k > 3 and k < 7 }");

	assert!(inverted.error.is_none(), "an inverted range must not raise: {:?}", inverted.error);
	assert_eq!(row_count(&inverted), 0);
	assert!(window.error.is_none(), "{:?}", window.error);
	assert_eq!(row_count(&window), 3);
}

#[test]
fn a_never_written_series_reads_as_empty() {
	// A never-written series must still answer one empty frame carrying its headers and #rownum.
	let db = TestDb::memory();
	db.admin("CREATE NAMESPACE test");
	db.admin("CREATE SERIES test::s { k: uint64, value: float64 } WITH { key: k }");

	let result = query(&db, "from test::s");

	assert!(result.error.is_none(), "a never-written series must not raise: {:?}", result.error);
	assert_eq!(result.frames.len(), 1, "an empty result still yields one frame");
	assert_eq!(result.frames[0].row_count(), 0);
	assert_eq!(column_names(&result.frames[0]), vec!["k", "value"]);
	assert!(has_rownum(&result.frames[0]), "the empty answer must show #rownum");
}

fn series_db() -> TestDb {
	// The clock must stay frozen so only the key rule seals, otherwise a slow machine fires the seal delay.
	let config = StorageConfig {
		series_tick_interval: Duration::from_milliseconds(50).unwrap(),
		series_bucket_width: SERIES_BUCKET_WIDTH,
		series_seal_delay: Duration::from_milliseconds(SERIES_SEAL_DELAY_MS).unwrap(),
		materialize: true,
		..StorageConfig::default()
	};
	let db = TestDb::from(
		db_embedded::memory()
			.with_storage_config(config)
			.with_runtime_config(
				RuntimeConfig::default().clock(Clock::Mock(MockClock::new(MOCK_EPOCH_NANOS))),
			)
			.build()
			.expect("build"),
	);
	db.admin("CREATE NAMESPACE test");
	db
}

fn insert_keys(db: &TestDb, target: &str, keys: impl IntoIterator<Item = u64>) {
	let rows: Vec<String> = keys.into_iter().map(|k| format!("{{ k: {k}, value: {k}.5 }}")).collect();
	db.command(&format!("INSERT {target} [{}]", rows.join(", ")));
}

fn insert_partition_keys(db: &TestDb, target: &str, region: &str, keys: impl IntoIterator<Item = u64>) {
	let rows: Vec<String> = keys.into_iter().map(|k| format!("{{ k: {k}, region: '{region}', n: {k} }}")).collect();
	db.command(&format!("INSERT {target} [{}]", rows.join(", ")));
}

fn uint64_cells(frames: &[Frame], name: &str) -> Vec<u64> {
	frames.iter()
		.flat_map(|frame| row_values(&frame.layout, &frame.rows, name))
		.map(|value| match value {
			Value::Uint64(k) => k,
			other => panic!("column {name}: expected Uint64, got {other:?}"),
		})
		.collect()
}

fn utf8_cells(frames: &[Frame], name: &str) -> Vec<String> {
	frames.iter()
		.flat_map(|frame| row_values(&frame.layout, &frame.rows, name))
		.map(|value| match value {
			Value::Utf8(s) => s,
			other => panic!("column {name}: expected Utf8, got {other:?}"),
		})
		.collect()
}

fn plain_series(db: &TestDb) {
	db.admin("CREATE SERIES test::s { k: uint64, value: float64 } WITH { key: k }");
}

#[test]
fn sealed_series_buckets_come_back_in_key_order() {
	// Sealed block rows and open bucket rows must merge newest first, otherwise the tiers come back interleaved.
	let db = series_db();
	plain_series(&db);
	insert_keys(&db, "test::s", 1..=25);
	await_sealed_rows(&db, "s", 19);

	let result = query(&db, "from test::s");
	assert!(result.error.is_none(), "{:?}", result.error);
	let keys = uint64_cells(&result.frames, "k");

	assert_eq!(keys, (1..=25).rev().collect::<Vec<u64>>());
}

#[test]
fn an_emptied_series_returns_no_rows_and_keeps_its_headers() {
	// A series emptied before any seal holds nothing, so reporting it as not yet sealed would invent rows.
	let db = series_db();
	plain_series(&db);
	insert_keys(&db, "test::s", 1..=5);

	db.command("DELETE test::s FILTER { k > 0 }");

	let result = query(&db, "from test::s");
	assert!(result.error.is_none(), "an emptied series must not raise a diagnostic");
	assert_eq!(row_count(&result), 0);
	let names = column_names(&result.frames[0]);
	assert!(names.contains(&"k".to_string()), "the headers must survive an empty result: {names:?}");
}

#[test]
fn an_emptied_series_scan_keeps_rownum() {
	// An emptied series has no blocks to read and must still answer with the #rownum its full scans carry.
	let db = series_db();
	plain_series(&db);
	insert_keys(&db, "test::s", 1..=5);

	db.command("DELETE test::s FILTER { k > 0 }");

	let empty = query(&db, "from test::s");
	assert!(empty.error.is_none(), "{:?}", empty.error);
	assert_eq!(row_count(&empty), 0);
	assert!(has_rownum(&empty.frames[0]), "an emptied series must keep #rownum");
}

#[test]
fn series_headers_are_the_key_and_the_data_columns() {
	// Headers that drift from the block schema hand back columns whose names do not match their data.
	let db = series_db();
	plain_series(&db);
	insert_keys(&db, "test::s", 1..=25);
	await_sealed_rows(&db, "s", 19);

	let result = query(&db, "from test::s");
	assert!(result.error.is_none(), "{:?}", result.error);

	assert_eq!(column_names(&result.frames[0]), vec!["k", "value"]);
}

#[test]
fn a_tagged_series_puts_the_tag_column_after_the_key() {
	// The "tag" column must sit between key and data columns, otherwise every data column gets the wrong name.
	let db = series_db();
	db.admin("CREATE ENUM test::status { Active, Inactive }");
	db.admin("CREATE SERIES test::tg { k: uint64, value: float64 } WITH { key: k, tag: test::status }");
	let rows: Vec<String> = (1..=25)
		.map(|k| {
			format!(
				"{{ k: {k}, value: {k}.5, tag: {} }}",
				if k % 2 == 0 {
					1
				} else {
					0
				}
			)
		})
		.collect();
	db.command(&format!("INSERT test::tg [{}]", rows.join(", ")));
	await_sealed_rows(&db, "tg", 19);

	let result = query(&db, "from test::tg");
	assert!(result.error.is_none(), "{:?}", result.error);

	assert_eq!(column_names(&result.frames[0]), vec!["k", "tag", "value"]);
}

#[test]
fn a_variant_tag_filter_returns_only_that_tag() {
	// The tag clause must match the block's "tag" column, otherwise the scan returns every variant.
	let db = series_db();
	db.admin("CREATE ENUM test::status { Active, Inactive }");
	db.admin("CREATE SERIES test::tg { k: uint64, value: float64 } WITH { key: k, tag: test::status }");
	let rows: Vec<String> = (1..=25)
		.map(|k| {
			format!(
				"{{ k: {k}, value: {k}.5, tag: {} }}",
				if k % 2 == 0 {
					1
				} else {
					0
				}
			)
		})
		.collect();
	db.command(&format!("INSERT test::tg [{}]", rows.join(", ")));
	await_sealed_rows(&db, "tg", 19);

	let result = query(&db, "from test::tg filter tag == 0");
	assert!(result.error.is_none(), "{:?}", result.error);
	let keys = uint64_cells(&result.frames, "k");

	assert_eq!(keys, vec![25, 23, 21, 19, 17, 15, 13, 11, 9, 7, 5, 3, 1]);
}

#[test]
fn a_key_range_trims_rows_inside_the_edge_bucket() {
	// The edge bucket must be opened and trimmed, otherwise pruning alone also returns keys 10 to 14.
	let db = series_db();
	plain_series(&db);
	insert_keys(&db, "test::s", 1..=25);
	await_sealed_rows(&db, "s", 19);

	let result = query(&db, "from test::s filter k >= 15");
	assert!(result.error.is_none(), "{:?}", result.error);
	let keys = uint64_cells(&result.frames, "k");

	assert_eq!(keys, (15..=25).rev().collect::<Vec<u64>>());
}

#[test]
fn a_key_range_prunes_the_buckets_outside_it() {
	// A window inside one bucket must exclude every neighbouring key; a count alone misses swapped bounds.
	let db = series_db();
	plain_series(&db);
	insert_keys(&db, "test::s", 1..=25);
	await_sealed_rows(&db, "s", 19);

	let result = query(&db, "from test::s filter k >= 12 and k < 16");
	assert!(result.error.is_none(), "{:?}", result.error);
	let keys = uint64_cells(&result.frames, "k");

	assert_eq!(keys, vec![15, 14, 13, 12]);
}

#[test]
fn a_partition_filter_returns_only_that_partition() {
	// Partitions share one series, so a scan that ignores the partition must not leak the other one's rows.
	let db = series_db();
	db.admin(
		"CREATE SERIES test::p { k: uint64, region: utf8, n: int32 } WITH { key: k, partition: { by: { region } } }",
	);
	insert_partition_keys(&db, "test::p", "us", 1..=25);
	insert_partition_keys(&db, "test::p", "eu", 1..=25);
	await_sealed_rows(&db, "p", 38);

	let result = query(&db, "from test::p filter region == 'us'");
	assert!(result.error.is_none(), "{:?}", result.error);
	let regions = utf8_cells(&result.frames, "region");

	assert_eq!(regions.len(), 25, "the filtered scan must return every us row: {regions:?}");
	assert!(regions.iter().all(|r| r == "us"), "another partition's rows leaked in: {regions:?}");
}

#[test]
fn a_quiet_partition_seals_once_the_seal_delay_elapses() {
	// An integer key partition that stops mid bucket never seals without the seal delay.
	let db = series_db();
	db.admin(
		"CREATE SERIES test::p { k: uint64, region: utf8, n: int32 } WITH { key: k, partition: { by: { region } } }",
	);
	insert_partition_keys(&db, "test::p", "us", 1..=5);

	assert!(series_blocks(&db, "p").is_empty(), "a bucket below the key rule must not seal on its own");

	db.mock_clock().advance_millis((SERIES_SEAL_DELAY_MS * 2) as u64);

	let blocks = await_sealed_rows(&db, "p", 5);
	for block in &blocks {
		assert_eq!(block.partition_values, vec![Value::Utf8("us".to_string())]);
	}
}

#[test]
fn a_store_run_seals_nothing_through_the_delay_while_the_clock_is_still() {
	// A forced pass must read the still clock, otherwise it seals through the delay.
	let db = series_db();
	db.admin(
		"CREATE SERIES test::p { k: uint64, region: utf8, n: int32 } WITH { key: k, partition: { by: { region } } }",
	);
	insert_partition_keys(&db, "test::p", "us", 1..=5);
	let trigger = db.progress().store().expect("materialization registers a store trigger");
	for _ in 0..3 {
		trigger.run();
	}
	let blocks = series_blocks(&db, "p");
	assert!(blocks.is_empty(), "a forced pass on a still clock must not seal: {blocks:?}");
}

#[test]
fn a_fast_partition_does_not_seal_a_slow_one() {
	// The key rule must read the writing partition's newest key, or a busy partition seals a quiet live bucket.
	let db = series_db();
	db.admin(
		"CREATE SERIES test::p { k: uint64, region: utf8, n: int32 } WITH { key: k, partition: { by: { region } } }",
	);
	insert_partition_keys(&db, "test::p", "us", 1..=25);
	insert_partition_keys(&db, "test::p", "eu", 1..=5);

	let blocks = await_sealed_rows(&db, "p", 19);
	let partitions: Vec<&Vec<Value>> = blocks.iter().map(|block| &block.partition_values).collect();

	assert!(
		partitions.iter().all(|values| **values == vec![Value::Utf8("us".to_string())]),
		"the quiet partition's open bucket was sealed: {partitions:?}"
	);
}
