// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![cfg(feature = "column")]

use reifydb::{
	Frame, WithSubsystem,
	testing::db::{TestDb, poll_until},
};
use reifydb_core::interface::catalog::column_block::{ColumnBlock, ColumnBlockSource};
use reifydb_sub_store::subsystem::StorageConfig;
use reifydb_test_harness::block_encoding::{DELTA, DeltaEncoding};
use reifydb_transaction::transaction::{Transaction, query::QueryTransaction};
use reifydb_value::{
	params::Params,
	value::{Value, duration::Duration, identity::IdentityId},
};

const SEALED: u64 = 19;
const INSERTED: u64 = 25;
const SYMBOLS: [&str; 3] = ["btc", "eth", "sol"];

const PRUNING_SERIES: &str = "CREATE SERIES test::s { k: uint64, t: datetime, value: int64, name: utf8, flag: bool, gone: Option(int64) } WITH { key: k }";

type Rows = Vec<Vec<(String, Value)>>;

struct Twins {
	sealed: TestDb,
	live: TestDb,
}

impl Twins {
	fn new(setup: &[&str]) -> Self {
		let twins = Self {
			sealed: db(true, 0),
			live: db(false, 0),
		};
		for rql in setup {
			twins.sealed.admin(rql);
			twins.live.admin(rql);
		}
		twins
	}

	fn command(&self, rql: &str) {
		self.sealed.command(rql);
		self.live.command(rql);
	}

	fn same(&self, rql: &str) -> Rows {
		// The live twin must hold no block, otherwise both sides read sealed rows and agree on the same bug.
		assert!(blocks(&self.live).is_empty(), "the live twin sealed rows");
		let sealed = rows(&self.sealed.query(rql));
		assert_eq!(sealed, rows(&self.live.query(rql)), "{rql}: sealing changed the answer");
		sealed
	}
}

fn db(materialize: bool, merge_buckets: u64) -> TestDb {
	// The clock must stay frozen so only the key rule seals, otherwise the open bucket's rows seal too.
	let config = StorageConfig {
		series_tick_interval: Duration::from_milliseconds(50).unwrap(),
		series_bucket_width: 10,
		series_seal_delay: Duration::from_milliseconds(500).unwrap(),
		series_merge_buckets: merge_buckets,
		materialize,
		..StorageConfig::default()
	};
	let db = TestDb::builder().memory(|builder| {
		builder.with_storage_config(config)
			.with_block_encodings(|encodings| encodings.register(DELTA, DeltaEncoding::new))
			.with_flow(|flow| flow)
	});
	db.admin("CREATE NAMESPACE test");
	db
}

fn blocks(db: &TestDb) -> Vec<ColumnBlock> {
	let engine = db.engine();
	let catalog = engine.catalog();
	let mut txn = engine.begin_query(IdentityId::system()).expect("begin query");
	let mut tx = Transaction::Query(&mut txn);
	let namespace = catalog.find_namespace_by_name(&mut tx, "test").expect("find namespace").expect("namespace");
	let series = catalog.find_series_by_name(&mut tx, namespace.id(), "s").expect("find series").expect("series");
	catalog.list_column_blocks_for_series(&mut tx, series.id).expect("list series blocks")
}

fn await_blocks(db: &TestDb, what: &str, done: impl Fn(&[ColumnBlock]) -> bool) -> Vec<ColumnBlock> {
	poll_until(
		|| {
			db.progress().store().expect("materialization registers a store trigger").run();
			let found = blocks(db);
			done(&found).then_some(found)
		},
		Duration::from_seconds(5).unwrap().to_std(),
	)
	.unwrap_or_else(|| panic!("{what} never happened, blocks are {:?}", blocks(db)))
}

fn await_sealed(db: &TestDb, want: u64) -> Vec<ColumnBlock> {
	await_blocks(db, &format!("a seal of {want} rows"), |found| {
		found.iter().map(|block| block.row_count).sum::<u64>() == want
	})
}

fn rows(frames: &[Frame]) -> Rows {
	frames.iter().flat_map(|frame| frame.to_rows()).map(|row| row.into_iter().collect()).collect()
}

fn cells(rows: &Rows, name: &str) -> Vec<Value> {
	rows.iter()
		.map(|row| {
			let cell = row.iter().find(|(column, _)| column == name);
			cell.unwrap_or_else(|| panic!("no column {name} in {row:?}")).1.clone()
		})
		.collect()
}

fn keys(rows: &Rows) -> Vec<u64> {
	cells(rows, "k")
		.into_iter()
		.map(|key| match key {
			Value::Uint64(k) => k,
			other => panic!("k holds {other:?}"),
		})
		.collect()
}

fn insert(keys: impl IntoIterator<Item = u64>, extra: impl Fn(u64) -> String) -> String {
	let rows: Vec<String> =
		keys.into_iter().map(|k| format!("{{ k: {k}, value: {}{} }}", value_of(k), extra(k))).collect();
	format!("INSERT test::s [{}]", rows.join(", "))
}

fn plain(_: u64) -> String {
	String::new()
}

fn symbol_of(k: u64) -> &'static str {
	SYMBOLS[(k % 3) as usize]
}

fn value_of(k: u64) -> i64 {
	// Steps must be irregular, otherwise a skipped or restarted decode can still give the inserted values.
	((k * 7919) % 1009) as i64 - 504
}

#[test]
fn a_late_live_row_comes_out_between_the_sealed_rows_around_it() {
	// Reading one tier after the other must never pass, so key 15 is live while its whole bucket is sealed.
	let db = db(true, 0);
	db.admin("CREATE SERIES test::s { k: uint64, value: int64 } WITH { key: k }");
	db.command(&insert((1..=INSERTED).filter(|k| *k != 15), plain));
	await_sealed(&db, SEALED - 1);
	let mut held = db.engine().begin_command(IdentityId::system()).expect("begin held command");

	let late = held.rql(&insert([15], plain), Params::None);
	assert!(late.error.is_none(), "{:?}", late.error);
	let read = held.rql("from test::s", Params::None);

	assert!(read.error.is_none(), "{:?}", read.error);
	assert_eq!(keys(&rows(&read.frames)), (1..=INSERTED).rev().collect::<Vec<_>>());
}

#[test]
fn a_reader_opened_before_a_seal_and_a_merge_sees_each_row_once() {
	// A block listed at any other version than the rows gives an older reader the moved rows twice or never.
	let db = db(true, 2);
	db.admin("CREATE SERIES test::s { k: uint64, value: int64 } WITH { key: k }");
	let read = |held: &mut QueryTransaction| {
		let result = held.rql("from test::s", Params::None);
		assert!(result.error.is_none(), "{:?}", result.error);
		keys(&rows(&result.frames))
	};
	db.command(&insert(1..=5, plain));
	let mut before_seal = db.engine().begin_query(IdentityId::system()).expect("begin query");
	assert!(blocks(&db).is_empty(), "the bucket sealed before the reader opened");

	db.command(&insert([12], plain));
	await_sealed(&db, 5);
	let mut before_merge = db.engine().begin_query(IdentityId::system()).expect("begin query");
	db.command(&insert([22], plain));
	await_blocks(&db, "the merge of both buckets", |found| found.len() == 1 && found[0].row_count == 6);

	assert_eq!(read(&mut before_seal), vec![5, 4, 3, 2, 1]);
	assert_eq!(read(&mut before_merge), vec![12, 5, 4, 3, 2, 1]);
	assert_eq!(keys(&rows(&db.query("from test::s"))), vec![22, 12, 5, 4, 3, 2, 1]);
}

#[test]
fn a_partitioned_series_keeps_its_row_order_after_sealing() {
	// The row store orders by partition before key, so a merge on key alone must never pass.
	let twins = Twins::new(&[
		"CREATE SERIES test::s { k: uint64, region: utf8, value: int64 } WITH { key: k, partition: { by: { region } } }",
	]);
	for region in ["us", "eu", "ap"] {
		twins.command(&insert(1..=INSERTED, |_| format!(", region: '{region}'")));
	}
	await_sealed(&twins.sealed, SEALED * 3);

	let read = twins.same("from test::s");

	assert_eq!(read.len() as u64, INSERTED * 3);
}

#[test]
fn a_dictionary_column_reads_the_same_after_sealing() {
	// Blocks keep dictionary ids, so a read that skips the lookup hands the user an id instead of the word.
	let twins = Twins::new(&[
		"CREATE DICTIONARY test::syms FOR utf8 AS uint16",
		"CREATE SERIES test::s { k: uint64, sym: utf8 with { dictionary: test::syms }, value: int64 } WITH { key: k }",
	]);
	twins.command(&insert(1..=INSERTED, |k| format!(", sym: '{}'", symbol_of(k))));
	await_sealed(&twins.sealed, SEALED);

	let read = twins.same("from test::s");

	let words: Vec<Value> = (1..=INSERTED).rev().map(|k| Value::Utf8(symbol_of(k).to_string())).collect();
	assert_eq!(cells(&read, "sym"), words);
}

#[test]
fn system_columns_read_the_same_after_sealing() {
	// The update must land before the seal, otherwise a sealed block that re-stamps #time on update goes unseen.
	let twins = Twins::new(&["CREATE SERIES test::s { k: uint64, value: int64 } WITH { key: k }"]);
	twins.command(&insert(1..=5, plain));
	for db in [&twins.sealed, &twins.live] {
		db.mock_clock().advance_millis(100);
	}
	twins.command("UPDATE test::s { value: 0 } FILTER { k == 3 }");
	twins.command(&insert([12], plain));
	await_sealed(&twins.sealed, 5);

	let read = twins.same("from test::s map { k, value, #rownum, #time }");

	let times: Vec<(u64, Value)> = keys(&read).into_iter().zip(cells(&read, "#time")).collect();
	let time_of = |key: u64| times.iter().find(|(k, _)| *k == key).map(|(_, time)| time.clone()).unwrap();
	assert_eq!(time_of(3), time_of(1), "the updated row must keep the #time of its insert");
	assert_ne!(time_of(12), time_of(1), "a row inserted after the clock moved must carry a later #time");
	for db in [&twins.sealed, &twins.live] {
		let leaked = db.try_query("from test::s map { k, #commit_version }");
		let code = leaked.map(|frames| rows(&frames)).map_err(|e| e.code.clone());
		assert_eq!(code, Err("QUERY_001".to_string()), "the block's commit version leaked");
	}
}

#[test]
fn later_ticks_never_seal_a_row_again() {
	// A seal that also reads the sealed rows writes them into a second block beside the late row.
	let db = db(true, 0);
	db.admin("CREATE SERIES test::s { k: uint64, value: int64 } WITH { key: k }");
	db.command(&insert(1..=INSERTED, plain));
	await_sealed(&db, SEALED);
	db.command(&insert([5], plain));
	let counts = |found: &[ColumnBlock]| found.iter().map(|b| (b.id, b.row_count)).collect::<Vec<_>>();
	let before = counts(&await_sealed(&db, SEALED + 1));

	let trigger = db.progress().store().expect("materialization registers a store trigger");
	for _ in 0..3 {
		trigger.run();
	}

	assert_eq!(counts(&blocks(&db)), before);
	assert_eq!(before.len(), 3, "two closed buckets and the late row");
	assert_eq!(rows(&db.query("from test::s")).len() as u64, INSERTED + 1);
}

#[test]
fn an_encoded_series_with_a_dictionary_reads_like_a_plain_one() {
	// A skipped decode returns stored deltas, and a decode that drops the dictionary returns ids.
	let dictionary = "CREATE DICTIONARY test::syms FOR utf8 AS uint16";
	let columns = "k: uint64, sym: utf8 with { dictionary: test::syms }, value: int64";
	let read = |with: &str| {
		let db = db(true, 0);
		db.admin(dictionary);
		db.admin(&format!("CREATE SERIES test::s {{ {columns} }} WITH {{ {with} }}"));
		db.command(&insert(1..=INSERTED, |k| format!(", sym: '{}'", symbol_of(k))));
		let sealed = await_sealed(&db, SEALED);
		(sealed, rows(&db.query("from test::s")))
	};

	let (_, plain) = read("key: k");
	let (_, encoded) = read("key: k, column: { encoding: { delta: { column: value } } }");

	assert_eq!(encoded, plain);
	let values: Vec<Value> = (1..=INSERTED).rev().map(|k| Value::Int64(value_of(k))).collect();
	assert_eq!(cells(&encoded, "value"), values);
	let words: Vec<Value> = (1..=INSERTED).rev().map(|k| Value::Utf8(symbol_of(k).to_string())).collect();
	assert_eq!(cells(&encoded, "sym"), words);
}

#[test]
fn a_deferred_view_over_sealed_rows_holds_them() {
	// A view filled from the row store alone silently starts without every row sealed before it existed.
	for (series, extra, view) in [
		(
			"CREATE SERIES test::s { k: uint64, value: int64 } WITH { key: k, tag: test::status }",
			"tag",
			"CREATE DEFERRED VIEW test::v { k: uint64, value: int64 } AS { FROM test::s MAP { k, value } }",
		),
		(
			"CREATE SERIES test::s { k: uint64, region: utf8, value: int64 } WITH { key: k, partition: { by: { region } } }",
			"region",
			"CREATE DEFERRED VIEW test::v { k: uint64, value: int64, region: utf8 } AS { FROM test::s MAP { k, value, region } }",
		),
	] {
		let twins = Twins::new(&["CREATE ENUM test::status { Active, Inactive }", series]);
		twins.command(&insert(1..=INSERTED, |k| match extra {
			"tag" => format!(", tag: {}", k % 2),
			_ => format!(", region: '{}'", symbol_of(k)),
		}));
		await_sealed(&twins.sealed, SEALED);

		for db in [&twins.sealed, &twins.live] {
			db.admin(view);
			assert!(db.await_all_flows(Duration::from_seconds(30).unwrap()), "the view never caught up");
		}
		let read = twins.same("from test::v");

		let mut found: Vec<(u64, Value)> = keys(&read).into_iter().zip(cells(&read, "value")).collect();
		found.sort_by_key(|(k, _)| *k);
		let want: Vec<(u64, Value)> = (1..=INSERTED).map(|k| (k, Value::Int64(value_of(k)))).collect();
		assert_eq!(found, want, "{view}");
	}
}

fn stamp(k: u64) -> String {
	format!("@2026-01-01T00:{:02}:{:02}Z", k / 60, k % 60)
}

fn ranged(block: &ColumnBlock, column: &str) -> Option<(Value, Value)> {
	block.find_stats(column).map(|range| (range.min.clone(), range.max.clone()))
}

fn pruning_extra(k: u64) -> String {
	format!(", t: {}, name: 'n{k:02}', flag: {}, gone: none", stamp(k), k % 2 == 0)
}

#[test]
fn a_seal_records_min_and_max_for_every_ordered_column_in_the_catalog() {
	// A block without stats is never pruned, and a range on bool or an all-none column would prune by nothing real.
	let db = db(true, 0);
	db.admin(PRUNING_SERIES);
	db.command(&insert(1..=INSERTED, pruning_extra));
	let sealed = await_sealed(&db, SEALED);
	for block in &sealed {
		let ColumnBlockSource::Series {
			start,
			end,
			..
		} = block.source;
		let keys: Vec<u64> = (start.max(1)..end).collect();
		let values: Vec<i64> = keys.iter().map(|k| value_of(*k)).collect();
		let (first, last) = (keys[0], keys[keys.len() - 1]);
		assert_eq!(ranged(block, "k"), Some((Value::Uint64(first), Value::Uint64(last))));
		let value_range =
			(Value::Int64(*values.iter().min().unwrap()), Value::Int64(*values.iter().max().unwrap()));
		assert_eq!(ranged(block, "value"), Some(value_range));
		let t = ranged(block, "t").expect("a datetime column has a range");
		assert!(t.0 < t.1, "the time range must span the block");
		assert_eq!(
			ranged(block, "name"),
			Some((Value::Utf8(format!("n{first:02}")), Value::Utf8(format!("n{last:02}"))))
		);
		assert_eq!(ranged(block, "flag"), None, "bool has no range");
		assert_eq!(ranged(block, "gone"), None, "an all-none column has no range");
	}
}

#[test]
fn an_encoded_block_and_a_merged_block_carry_stats_of_the_user_values() {
	// Stats taken after the delta encoding would hold step sizes, not values, and prune matching rows.
	let db = db(true, 2);
	db.admin("CREATE SERIES test::s { k: uint64, value: int64 } WITH { key: k, column: { encoding: { delta: { column: value } } } }");
	db.command(&insert(1..=5, plain));
	db.command(&insert([12], plain));
	await_sealed(&db, 5);
	db.command(&insert([22], plain));
	let merged =
		await_blocks(&db, "the merge of both buckets", |found| found.len() == 1 && found[0].row_count == 6);
	let values: Vec<i64> = [1, 2, 3, 4, 5, 12].iter().map(|k| value_of(*k)).collect();
	let want = (Value::Int64(*values.iter().min().unwrap()), Value::Int64(*values.iter().max().unwrap()));
	assert_eq!(ranged(&merged[0], "value"), Some(want));
	assert_eq!(ranged(&merged[0], "k"), Some((Value::Uint64(1), Value::Uint64(12))));
}

#[test]
fn filters_on_any_ordered_column_answer_the_same_after_sealing() {
	// Block and chunk pruning may only skip rows that cannot match, so every filter must match the live twin.
	let twins = Twins::new(&[PRUNING_SERIES]);
	twins.command(&insert(1..=INSERTED, pruning_extra));
	await_sealed(&twins.sealed, SEALED);
	let filters = [
		format!("t >= {} and t < {}", stamp(12), stamp(15)),
		format!("t > {}", stamp(19)),
		"k >= 15".to_string(),
		"k == 3".to_string(),
		"value > 300".to_string(),
		"value <= -400 and k < 22".to_string(),
		"name == 'n07'".to_string(),
		"name >= 'n18'".to_string(),
		"200 < value".to_string(),
		"value > 300 or k == 2".to_string(),
		"value == 99999".to_string(),
	];
	for filter in filters {
		let sealed = twins.same(&format!("from test::s filter {{ {filter} }}"));
		let all = twins.same("from test::s");
		assert!(sealed.len() <= all.len(), "{filter}");
	}
	let none = twins.same("from test::s filter { value == 99999 }");
	assert!(none.is_empty());
}
