// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![cfg(all(feature = "column", reifydb_target = "host"))]

use std::{
	path::Path,
	sync::atomic::{AtomicBool, AtomicU64, Ordering},
	thread,
	time::Instant,
};

use reifydb::ResultSet;
use reifydb_model::interface::catalog::column_block::ColumnBlock;
use reifydb_store_column::store::ColumnStore;
use reifydb_sub_store::subsystem::StorageConfig;
use reifydb_testing::{db::TestDb, prelude::*};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	params::Params,
	value::{Value, duration::Duration, identity::IdentityId},
};

type Rows = Vec<Vec<(String, Value)>>;

fn db(materialize: bool, width: u64) -> TestDb {
	merging_db(materialize, width, 0)
}

fn merging_db(materialize: bool, width: u64, merge_buckets: u64) -> TestDb {
	// The clock must stay frozen so only the key rule seals, otherwise the open bucket's rows seal too.
	let config = StorageConfig {
		series_tick_interval: Duration::from_milliseconds(50).unwrap(),
		series_bucket_width: width,
		series_seal_delay: Duration::from_milliseconds(500).unwrap(),
		series_merge_buckets: merge_buckets,
		materialize,
		..StorageConfig::default()
	};
	let db = TestDb::builder().with_storage_config(config).memory();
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

fn sealed_rows(db: &TestDb) -> u64 {
	blocks(db).iter().map(|block| block.row_count).sum()
}

fn await_sealed(db: &TestDb, want: u64) {
	db.poll_until(
		|| {
			db.progress().store().expect("materialization registers a store trigger").run();
			(sealed_rows(db) == want).then_some(())
		},
		Duration::from_seconds(5).unwrap().to_std(),
	)
	.unwrap_or_else(|| panic!("test::s never sealed {want} rows, blocks hold {}", sealed_rows(db)));
}

fn rows(result_sets: &[ResultSet]) -> Rows {
	result_sets.iter().flat_map(|result_set| result_set.to_rows()).map(|row| row.into_iter().collect()).collect()
}

struct Lcg(u64);

impl Lcg {
	fn next(&mut self, below: u64) -> u64 {
		// The high bits must be used, otherwise the low bits of this generator repeat with a short period.
		self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
		(self.0 >> 33) % below
	}
}

struct Twins {
	sealed: TestDb,
	live: TestDb,
}

#[derive(Clone, Copy, PartialEq)]
enum Shape {
	Plain,
	Partitioned,
	Tagged,
}

impl Twins {
	fn new(setup: &[&str]) -> Self {
		Self::merging(0, setup)
	}

	fn merging(merge_buckets: u64, setup: &[&str]) -> Self {
		let twins = Self {
			sealed: merging_db(true, 10, merge_buckets),
			live: merging_db(false, 10, merge_buckets),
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

	fn seal(&self) {
		// Several runs must pass, otherwise a bucket deferred by a write conflict stays live.
		for _ in 0..3 {
			self.sealed.progress().store().expect("materialization registers a store trigger").run();
		}
	}

	fn same(&self, rql: &str, step: &str) -> Rows {
		// The live twin must hold no block, otherwise both sides read sealed rows and agree on the same bug.
		assert!(blocks(&self.live).is_empty(), "the live twin sealed rows");
		let sealed =
			self.sealed.try_query(rql).map(|result_sets| rows(&result_sets)).map_err(|e| e.code.clone());
		let live = self.live.try_query(rql).map(|result_sets| rows(&result_sets)).map_err(|e| e.code.clone());
		assert_eq!(sealed, live, "{step}: {rql}: sealing changed the answer");
		sealed.unwrap_or_default()
	}

	fn dml_all_or_nothing(&self, rql: &str, step: &str) -> bool {
		// A refused command must leave the sealed twin unchanged, so the live twin skips it and both stay
		// equal.
		let before = rows(&self.sealed.query("from test::s"));
		match self.sealed.try_command(rql) {
			Ok(_) => {
				self.live.command(rql);
				true
			}
			Err(e) => {
				assert_eq!(e.code, "SERIES_004", "{step}: {rql}: {}", e.message);
				assert_eq!(
					rows(&self.sealed.query("from test::s")),
					before,
					"{step}: {rql}: a refused command wrote"
				);
				false
			}
		}
	}
}

fn run_twin_model(series: &str, shape: Shape, merge_buckets: u64, seed: u64) {
	let partitioned = shape == Shape::Partitioned;
	let twins = Twins::merging(merge_buckets, &["CREATE ENUM test::status { Active, Inactive }", series]);
	let mut rng = Lcg(seed);
	let mut next_id = 0;
	let mut front = 20;
	let mut sealed_some = false;
	let mut refused = 0;
	for step in 0..60 {
		let what = match rng.next(10) {
			0..=5 => {
				let count = 1 + rng.next(8);
				let mut batch = Vec::new();
				for _ in 0..count {
					next_id += 1;
					let k = match rng.next(4) {
						0 => rng.next(front),
						_ => front - rng.next(20.min(front)),
					};
					let p = ["a", "b", "c"][rng.next(3) as usize];
					let v = rng.next(1000) as i64 - 500;
					let extra = match shape {
						Shape::Partitioned => format!(", p: '{p}'"),
						Shape::Tagged => format!(", tag: {}", rng.next(2)),
						Shape::Plain => String::new(),
					};
					batch.push(format!(
						"{{ k: {k}, id: {next_id}, v: {v}, n: 'n{}'{extra} }}",
						v % 7
					));
				}
				front += rng.next(12);
				twins.command(&format!("INSERT test::s [{}]", batch.join(", ")));
				format!("insert of {count} below {front}")
			}
			6..=7 => {
				let low = rng.next(front);
				let rql = format!(
					"UPDATE test::s {{ v: v + 1000 }} FILTER {{ k >= {low} and k < {} }}",
					low + 6
				);
				refused +=
					u64::from(!twins.dml_all_or_nothing(&rql, &format!("seed {seed} step {step}")));
				format!("update from {low}")
			}
			_ => {
				let low = rng.next(front);
				let rql = format!(
					"DELETE test::s FILTER {{ k >= {low} and k < {} and id % 2 == 0 }}",
					low + 6
				);
				refused +=
					u64::from(!twins.dml_all_or_nothing(&rql, &format!("seed {seed} step {step}")));
				format!("delete from {low}")
			}
		};
		if rng.next(3) > 0 {
			twins.seal();
		}
		sealed_some |= !blocks(&twins.sealed).is_empty();
		let step_name = format!("seed {seed} step {step} ({what})");
		let low = rng.next(front);
		let high = low + rng.next(25);
		let v = rng.next(1000) as i64 - 500;
		twins.same("from test::s", &step_name);
		twins.same("from test::s sort { id: asc }", &step_name);
		twins.same(&format!("from test::s filter {{ k >= {low} and k < {high} }}"), &step_name);
		twins.same(&format!("from test::s filter {{ k > {low} and k <= {high} }}"), &step_name);
		twins.same(&format!("from test::s filter {{ k == {low} }}"), &step_name);
		twins.same(&format!("from test::s filter {{ v > {v} }}"), &step_name);
		twins.same(&format!("from test::s filter {{ v <= {v} and k < {high} }}"), &step_name);
		twins.same(&format!("from test::s filter {{ id == {} }}", 1 + rng.next(next_id.max(1))), &step_name);
		twins.same(&format!("from test::s filter {{ id > {} }}", rng.next(next_id.max(1))), &step_name);
		twins.same("from test::s filter { n == 'n3' }", &step_name);
		twins.same("from test::s filter { n > 'n2' and n < 'n5' }", &step_name);
		twins.same(
			"from test::s aggregate { c: math::count(id), s: math::sum(v), mn: math::min(k), mx: math::max(k) }",
			&step_name,
		);
		twins.same(&format!("from test::s filter {{ k < {high} }} take 5"), &step_name);
		if shape == Shape::Tagged {
			twins.same("from test::s filter { tag == 0 }", &step_name);
			twins.same(&format!("from test::s filter {{ tag == 1 and k >= {low} }}"), &step_name);
		}
		if partitioned {
			twins.same("from test::s filter { p == 'a' }", &step_name);
			twins.same(&format!("from test::s filter {{ p == 'b' and k >= {low} }}"), &step_name);
			twins.same(&format!("from test::s filter {{ p != 'c' and v > {v} }}"), &step_name);
		}
	}
	assert!(sealed_some, "seed {seed}: no bucket ever sealed, so the twins never differed");
	assert!(refused > 0, "seed {seed}: no command ever met a sealed row");
}

#[test]
fn a_sealing_series_answers_like_an_unsealed_twin_after_every_random_write() {
	// Without one home per row, a late, duplicate or rewritten key is read twice, never, or out of order once a
	// bucket seals.
	for (merge_buckets, seed) in [(0, 1), (0, 2), (2, 3), (3, 4)] {
		run_twin_model(
			"CREATE SERIES test::s { k: uint64, id: uint64, v: int64, n: utf8 } WITH { key: k }",
			Shape::Plain,
			merge_buckets,
			seed,
		);
	}
}

#[test]
fn a_sealing_partitioned_series_answers_like_an_unsealed_twin_after_every_random_write() {
	// Without the partition in the block address, a sealed row answers a filter on another partition.
	for (merge_buckets, seed) in [(0, 5), (0, 6), (2, 7)] {
		run_twin_model(
			"CREATE SERIES test::s { k: uint64, p: utf8, id: uint64, v: int64, n: utf8 } WITH { key: k, partition: { by: { p } } }",
			Shape::Partitioned,
			merge_buckets,
			seed,
		);
	}
}

#[test]
fn a_sealing_tagged_series_answers_like_an_unsealed_twin_after_every_random_write() {
	// Without the tag in the block rows, a sealed row answers the filter of another variant.
	for (merge_buckets, seed) in [(0, 8), (2, 9)] {
		run_twin_model(
			"CREATE SERIES test::s { k: uint64, id: uint64, v: int64, n: utf8 } WITH { key: k, tag: test::status }",
			Shape::Tagged,
			merge_buckets,
			seed,
		);
	}
}

#[test]
fn block_pruning_keeps_every_row_the_filter_keeps_at_the_edges_of_each_ordered_type() {
	// A bound rounded through a float would prune the block that holds 9007199254740993 or the largest integer.
	let twins = Twins::new(&[
		"CREATE SERIES test::s { k: uint64, f: float64, g: float32, d: decimal, i: int64, u: uint64, t: datetime, n: utf8 } WITH { key: k }",
	]);
	twins.command(
		"INSERT test::s [{ k: 1, f: 9007199254740992.0, g: 16777216.0, d: 0.1, i: 9007199254740993, u: 18446744073709551615, t: @2025-01-01T00:00:00.123456789Z, n: '' }, { k: 2, f: 0.1, g: 0.1, d: 0.3000000001, i: 9223372036854775807, u: 9007199254740993, t: @2025-01-01T00:00:00.123456790Z, n: 'é' }, { k: 13, f: -0.0, g: -1.5, d: -0.1, i: -9223372036854775808, u: 0, t: @1970-01-01T00:00:00Z, n: 'a' }, { k: 14, f: 0.0, g: 3.4e38, d: 0.0, i: -9007199254740993, u: 9007199254740992, t: @2262-01-01T00:00:00Z, n: 'aa' }, { k: 35, f: 1.0, g: 1.0, d: 1.0, i: 1, u: 1, t: @2025-01-01T00:00:00Z, n: 'z' }]",
	);
	await_sealed(&twins.sealed, 4);
	let count = |rql: &str| {
		twins.same(&format!("from test::s filter {{ k < 30 and {rql} }} map {{ k }}"), "edges").len()
	};

	assert_eq!(count("i > 9007199254740992"), 2);
	assert_eq!(count("i == 9007199254740993"), 1);
	assert_eq!(count("i < 9007199254740993"), 2);
	assert_eq!(count("i >= 9223372036854775807"), 1);
	assert_eq!(count("i < 9223372036854775808"), 4);
	assert_eq!(count("i <= -9223372036854775808"), 1);
	assert_eq!(count("i < -9007199254740992"), 2);
	assert_eq!(count("i > -9223372036854775809"), 4);
	assert_eq!(count("u > 18446744073709551614"), 1);
	assert_eq!(count("u < 18446744073709551616"), 4);
	assert_eq!(count("u >= 9007199254740993"), 2);
	assert_eq!(count("u < 9007199254740993"), 2);
	assert_eq!(count("u > -1"), 4);
	assert_eq!(count("t > @2025-01-01T00:00:00.123456789Z"), 2);
	assert_eq!(count("t < @2025-01-01T00:00:00.123456790Z"), 2);
	assert_eq!(count("t == @2025-01-01T00:00:00.123456789Z"), 1);
	assert_eq!(count("n > ''"), 3);
	assert_eq!(count("n == ''"), 1);
	assert_eq!(count("n < 'aa'"), 2);
	assert_eq!(count("n >= 'é'"), 1);
	assert_eq!(count("'f' > n"), 3);
	for filter in [
		"f < 9007199254740993",
		"f >= 9007199254740993",
		"f > 9007199254740991",
		"f == 9007199254740993",
		"f > 0.1",
		"f >= 0.1",
		"f <= 0.1",
		"f < 0.1",
		"f == 0.1",
		"f > 0.1000000000000000000001",
		"f < 0.0",
		"f <= -0.0",
		"f == 0.0",
		"f > -0.0",
		"g > 0.1",
		"g >= 0.1",
		"g <= 0.1",
		"g < 16777217",
		"g >= 16777217",
		"g > 3.4e38",
		"g < -1.5",
		"d > 0.3",
		"d <= 0.3",
		"d < 0.1",
		"d >= 0.30000000001",
		"d < -0.1",
		"d <= -0.1",
		"i > 9007199254740993.5",
		"i > 9223372036854775806.5",
		"u < 9007199254740993.5",
	] {
		count(filter);
	}
}

#[test]
fn sealed_columns_of_every_type_hand_back_the_live_values() {
	// A column codec that drops none, an empty or long text, or an extreme value changes the row once it seals.
	let long = "x".repeat(70_000);
	let twins = Twins::new(&[
		"CREATE DICTIONARY test::syms FOR utf8 AS uint16",
		"CREATE SERIES test::s { k: uint64, b: bool, i8: int8, i16: int16, i32: int32, i64: int64, i128: int128, u8: uint8, u16: uint16, u32: uint32, u64: uint64, u128: uint128, f32: float32, f64: float64, d: decimal, s: utf8, sym: utf8 with { dictionary: test::syms }, dt: date, tm: time, ts: datetime, on: Option(int64), os: Option(utf8), ob: Option(bool), of: Option(float64), all_none: Option(int32), none_text: Option(utf8) } WITH { key: k }",
	]);
	twins.command(&format!(
		"INSERT test::s [{{ k: 1, b: true, i8: -128, i16: -32768, i32: -2147483648, i64: -9223372036854775808, i128: -170141183460469231731687303715884105728, u8: 0, u16: 0, u32: 0, u64: 0, u128: 0, f32: -3.4e38, f64: -12345678901234567890.5, d: -0.1, s: '', sym: '', dt: @1970-01-01, tm: @00:00:00, ts: @1970-01-01T00:00:00Z, on: none, os: '', ob: none, of: none, all_none: none, none_text: none }}, {{ k: 2, b: false, i8: 127, i16: 32767, i32: 2147483647, i64: 9223372036854775807, i128: 170141183460469231731687303715884105727, u8: 255, u16: 65535, u32: 4294967295, u64: 18446744073709551615, u128: 340282366920938463463374607431768211455, f32: 3.4e38, f64: 12345678901234567890.5, d: 12345678.123456789, s: '{long}', sym: 'eth', dt: @9999-12-31, tm: @23:59:59.999999999, ts: @2262-04-11T23:47:16.854775807Z, on: 9223372036854775807, os: none, ob: false, of: -0.0, all_none: none, none_text: none }}, {{ k: 3, b: true, i8: 0, i16: 0, i32: 0, i64: 0, i128: 0, u8: 1, u16: 1, u32: 1, u64: 1, u128: 1, f32: 0.1, f64: 0.1, d: 0.0, s: 'é 日本 q', sym: '', dt: @2024-02-29, tm: @12:00:00, ts: @2025-01-01T00:00:00.000000001Z, on: -1, os: 'é', ob: true, of: 0.000000000001, all_none: none, none_text: none }}, {{ k: 15, b: true, i8: 0, i16: 0, i32: 0, i64: 0, i128: 0, u8: 1, u16: 1, u32: 1, u64: 1, u128: 1, f32: 0.5, f64: 0.5, d: 0.0, s: 'live', sym: 'btc', dt: @2024-02-29, tm: @12:00:00, ts: @2025-01-01T00:00:00Z, on: 1, os: 'x', ob: true, of: 1.0, all_none: none, none_text: none }}]"
	));
	await_sealed(&twins.sealed, 3);

	let found = twins.same("from test::s", "every type");
	assert_eq!(found.len(), 4);
	let text = found.iter().find(|row| row.iter().any(|(name, value)| name == "k" && *value == Value::Uint64(2)));
	let text = text.expect("key 2").iter().find(|(name, _)| name == "s").expect("s").1.to_string();
	assert_eq!(text.len(), 70_000);
	assert_eq!(twins.same("from test::s filter { is::none(all_none) }", "every type").len(), 4);
	assert_eq!(twins.same("from test::s filter { is::none(os) }", "every type").len(), 1);
	assert_eq!(twins.same("from test::s filter { os == '' }", "every type").len(), 1);
	assert_eq!(twins.same("from test::s filter { sym == '' }", "every type").len(), 2);
	assert_eq!(twins.same("from test::s filter { s == '' }", "every type").len(), 1);
	twins.same(
		"from test::s aggregate { c: math::count(all_none), s: math::sum(on), m: math::max(of) }",
		"every type",
	);
}

#[test]
fn a_series_keeps_its_rows_through_a_restart_in_every_seal_state() {
	// A block or a live row that does not survive the restart, or survives twice, changes the scan.
	let dir = tempfile::tempdir().expect("create dir");
	let open = |path: &Path| -> TestDb {
		let config = StorageConfig {
			series_tick_interval: Duration::from_milliseconds(50).unwrap(),
			series_bucket_width: 10,
			series_seal_delay: Duration::from_seconds(100_000).unwrap(),
			series_merge_buckets: 0,
			materialize: true,
			..StorageConfig::default()
		};
		let store = ColumnStore::host(path.join("columns")).expect("open column dir");
		TestDb::builder()
			.with_storage_config(config)
			.with_column_store(store)
			.sqlite_at(path.join("db.reifydb"))
	};
	let scan = |db: &TestDb| -> Vec<(String, String)> {
		rows(&db.query("from test::s")).iter().map(|row| (row[0].1.to_string(), row[1].1.to_string())).collect()
	};
	let model = |keys: &[u64]| -> Vec<(String, String)> {
		let mut keys = keys.to_vec();
		keys.sort_unstable_by(|left, right| right.cmp(left));
		keys.iter().map(|k| (k.to_string(), (k * 3).to_string())).collect()
	};
	let insert = |db: &TestDb, keys: &[u64]| {
		let values: Vec<String> = keys.iter().map(|k| format!("{{ k: {k}, v: {} }}", k * 3)).collect();
		db.command(&format!("INSERT test::s [{}]", values.join(", ")));
	};
	let mut held: Vec<u64> = (1..=25).collect();

	let mut db = open(dir.path());
	db.admin("CREATE NAMESPACE test");
	db.admin("CREATE SERIES test::s { k: uint64, v: uint64 } WITH { key: k }");
	insert(&db, &held);
	assert_eq!(scan(&db), model(&held), "unsealed");
	db.stop();
	drop(db);

	let mut db = open(dir.path());
	assert_eq!(sealed_rows(&db), 0);
	assert_eq!(scan(&db), model(&held), "unsealed, after restart");
	await_sealed(&db, 19);
	assert_eq!(scan(&db), model(&held), "half sealed");
	db.stop();
	drop(db);

	let mut db = open(dir.path());
	assert_eq!(sealed_rows(&db), 19);
	assert_eq!(scan(&db), model(&held), "half sealed, after restart");
	let late: Vec<u64> = (30..=44).collect();
	insert(&db, &late);
	held.extend(&late);
	db.command("INSERT test::s [{ k: 0, v: 0 }]");
	held.push(0);
	db.command("DELETE test::s FILTER { k >= 43 }");
	held.retain(|k| *k < 43);
	assert_eq!(scan(&db), model(&held), "late and new rows over sealed blocks");
	db.stop();
	drop(db);

	let mut db = open(dir.path());
	assert_eq!(scan(&db), model(&held), "late and new rows over sealed blocks, after restart");
	await_sealed(&db, 36);
	assert_eq!(scan(&db), model(&held), "late row sealed into its old bucket");
	db.stop();
	drop(db);

	let mut db = open(dir.path());
	assert_eq!(sealed_rows(&db), 36);
	assert_eq!(scan(&db), model(&held), "late row sealed, after restart");
	assert_eq!(rows(&db.query("from test::s filter { k >= 9 and k < 31 }")).len(), 18);
	db.stop();
}

#[test]
fn filters_that_cannot_prune_a_block_answer_like_the_unsealed_twin() {
	// A bound taken from a renamed column, a variable, or under or, not and a function would prune a block that
	// holds a match.
	let twins = Twins::new(&[
		"CREATE SERIES test::s { k: uint64, f: float64, d: decimal, v: int64, n: utf8, o: Option(int64) } WITH { key: k }",
	]);
	twins.command(
		"INSERT test::s [{ k: 1, f: -0.0, d: 0.5, v: 5, n: 'b', o: none }, { k: 11, f: 0.0, d: 0.50, v: -7, n: 'B', o: 3 }, { k: 21, f: 2.5, d: 100.0, v: 100, n: 'ä', o: none }, { k: 45, f: 1.0, d: 1.0, v: 1, n: 'z', o: 1 }]",
	);
	await_sealed(&twins.sealed, 3);
	assert_eq!(blocks(&twins.sealed).len(), 3, "each sealed row must sit alone in its block");

	for rql in [
		"from test::s filter { f == 0.0 } map { k }",
		"from test::s filter { f == -0.0 } map { k }",
		"from test::s filter { f >= 0.0 } map { k }",
		"from test::s filter { f <= -0.0 } map { k }",
		"from test::s filter { f > -0.0 } map { k }",
		"from test::s filter { f < 0.0 } map { k }",
		"from test::s filter { f == 0 } map { k }",
		"from test::s filter { f >= 0 } map { k }",
		"from test::s filter { d == 0.5 } map { k }",
		"from test::s filter { d == 0.50 } map { k }",
		"from test::s filter { d == 0.500000000000 } map { k }",
		"from test::s filter { d >= 0.5 } map { k }",
		"from test::s filter { d <= 0.5 } map { k }",
		"from test::s filter { d > 0.49 } map { k }",
		"from test::s filter { d < 0.51 } map { k }",
		"from test::s filter { d > 0.4999999999999 } map { k }",
		"from test::s filter { d < 0.5000000000001 } map { k }",
		"from test::s filter { d == 100 } map { k }",
		"from test::s filter { d >= 100 } map { k }",
		"from test::s filter { d < 100 } map { k }",
		"from test::s filter { d > 99.99999 } map { k }",
		"from test::s filter { d <= 1e2 } map { k }",
		"from test::s filter { d == 1e2 } map { k }",
		"from test::s filter { f == 25e-1 } map { k }",
		"from test::s map { k, v: v * -1 } filter { v > 0 }",
		"from test::s map { k, v: 0 - v } filter { v == 7 }",
		"from test::s extend { w: v } map { k, v: w + 1000 } filter { v > 500 }",
		"from test::s map { k, v: k } filter { v < 12 }",
		"from test::s map { v: n, k } filter { v == 'b' }",
		"from test::s map { k: v, n } filter { k == 5 }",
		"from test::s map { k: v, n } filter { k < 0 }",
		"from test::s map { k: v, n } filter { k >= 100 }",
		"from test::s map { k, n: v } filter { n > 50 }",
		"from test::s filter { n == 'B' } map { k }",
		"from test::s filter { n > 'a' } map { k }",
		"from test::s filter { n >= 'ä' } map { k }",
		"from test::s filter { n < 'a' } map { k }",
		"from test::s filter { n > 'Z' and n < 'c' } map { k }",
		"from test::s filter { o == none } map { k }",
		"from test::s filter { not (o > 1) } map { k }",
		"from test::s filter { o < 2 or v > 50 } map { k }",
		"from test::s filter { v > 50 or v < 0 } map { k }",
		"from test::s filter { not (v > 0) } map { k }",
		"from test::s filter { v != 5 } map { k }",
		"from test::s filter { v between 4 and 6 } map { k }",
		"from test::s filter { v in [5, 100] } map { k }",
		"from test::s filter { v + 0 > 50 } map { k }",
		"from test::s filter { -v > 6 } map { k }",
		"from test::s filter { v > -8 and v < -6 } map { k }",
		"from test::s filter { v == -7 } map { k }",
		"from test::s filter { -7 == v } map { k }",
		"from test::s filter { 100 <= v } map { k }",
		"from test::s filter { 100 < v } map { k }",
		"from test::s filter { v == 5.0 } map { k }",
		"from test::s filter { v > 4.5 and v < 5.5 } map { k }",
		"from test::s filter { v == v } map { k }",
		"from test::s filter { v > k } map { k }",
		"let $x = 100; from test::s filter { v >= $x } map { k }",
		"let $x = 100.5; from test::s filter { v < $x } map { k }",
		"let $x = -7; from test::s filter { v == $x } map { k }",
		"let $x = 'b'; from test::s filter { n == $x } map { k }",
		"let $x = 0.5; from test::s filter { d == $x } map { k }",
		"let $x = 0; from test::s filter { f == $x } map { k }",
		"let $x = 5; from test::s filter { v == $x } map { k }; let $x = 100; from test::s filter { v == $x } map { k }",
		"from test::s take 2 filter { v > 50 } map { k }",
		"from test::s sort { v: asc } take 2 filter { v > 50 } map { k }",
		"from test::s aggregate { v: math::sum(v) } by { n } filter { v > 50 }",
		"from test::s distinct { v } filter { v > 50 }",
	] {
		twins.same(rql, "pruning");
	}
	assert_eq!(twins.same("from test::s filter { f == 0.0 } map { k }", "pruning").len(), 2);
	assert_eq!(twins.same("from test::s filter { d == 0.50 } map { k }", "pruning").len(), 2);
	assert_eq!(twins.same("from test::s map { k, v: v * -1 } filter { v > 0 }", "pruning").len(), 1);
	assert_eq!(twins.same("from test::s map { k: v, n } filter { k < 0 }", "pruning").len(), 1);
}

#[test]
fn rows_written_while_their_bucket_seals_are_read_exactly_once_by_every_scan() {
	// Without a conflict between a seal and a late write, the row lands in a drained bucket twice or not at all.
	let db = db(true, 10);
	db.admin("CREATE SERIES test::s { k: uint64, id: uint64 } WITH { key: k }");
	let engine = db.engine().clone();
	let stop = AtomicBool::new(false);
	let committed: Vec<AtomicU64> = (0..3).map(|_| AtomicU64::new(0)).collect();
	let scans = AtomicU64::new(0);
	let started = Instant::now();
	let limit = Duration::from_seconds(5).unwrap().to_std();
	let ids_of = |result_sets: &[ResultSet]| -> Vec<u64> {
		rows(result_sets)
			.iter()
			.map(|row| match row.iter().find(|(name, _)| name == "id").expect("id").1 {
				Value::Uint64(id) => id,
				ref other => panic!("id holds {other:?}"),
			})
			.collect()
	};
	let written: Vec<Vec<u64>> = thread::scope(|scope| {
		let writers: Vec<_> = (0..3u64)
			.map(|writer| {
				let engine = engine.clone();
				let committed = &committed;
				let scans = &scans;
				scope.spawn(move || {
					let mut rng = Lcg(writer + 1);
					let mut done = Vec::new();
					for n in 0..150u64 {
						// Without this wait a starved reader never scans; the limit must
						// release it if the reader died.
						while n % 25 == 0
							&& scans.load(Ordering::SeqCst) <= n / 25 && started.elapsed()
							< limit
						{
							thread::yield_now();
						}
						let id = writer * 1000 + n;
						let front = 10 + n * 2;
						let k = match rng.next(3) {
							0 => rng.next(front),
							_ => front - rng.next(10),
						};
						let rql = format!("INSERT test::s [{{ k: {k}, id: {id} }}]");
						let mut attempts = 0;
						loop {
							let mut command = engine
								.begin_command(IdentityId::system())
								.expect("begin command");
							let result = command.rql(&rql, Params::None);
							if result.error.is_none() && command.commit().is_ok() {
								done.push(id);
								committed[writer as usize]
									.store(n + 1, Ordering::SeqCst);
								break;
							}
							attempts += 1;
							assert!(
								attempts < 1000,
								"writer {writer} never committed row {id}"
							);
						}
					}
					done
				})
			})
			.collect();
		let sealer = scope.spawn(|| {
			while !stop.load(Ordering::SeqCst) {
				db.progress().store().expect("materialization registers a store trigger").run();
			}
		});
		let reader = scope.spawn(|| {
			while !stop.load(Ordering::SeqCst) {
				let before: Vec<u64> =
					committed.iter().map(|count| count.load(Ordering::SeqCst)).collect();
				let mut found = ids_of(&db.query("from test::s"));
				found.sort_unstable();
				assert!(
					found.windows(2).all(|pair| pair[0] != pair[1]),
					"a scan read a row twice: {found:?}"
				);
				for (writer, count) in before.iter().enumerate() {
					let own = found.iter().filter(|id| **id / 1000 == writer as u64).count() as u64;
					assert!(
						own >= *count,
						"a scan missed a committed row of writer {writer}: {own} of {count}"
					);
				}
				scans.fetch_add(1, Ordering::SeqCst);
			}
			scans.load(Ordering::SeqCst)
		});
		let written = writers.into_iter().map(|writer| writer.join().expect("writer")).collect();
		stop.store(true, Ordering::SeqCst);
		sealer.join().expect("sealer");
		assert!(reader.join().expect("reader") > 5, "the reader never scanned during the race");
		written
	});
	db.progress().store().expect("materialization registers a store trigger").run();

	let mut want: Vec<u64> = written.concat();
	want.sort_unstable();
	assert_eq!(want.len(), 450);
	let mut found = ids_of(&db.query("from test::s"));
	found.sort_unstable();
	assert_eq!(found, want);
	assert!(sealed_rows(&db) > 300, "only {} rows sealed, so no write raced a seal", sealed_rows(&db));
}
