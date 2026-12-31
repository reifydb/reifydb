// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{ops::Range, path::Path};

use reifydb::{SqliteConfig, Value, value::value::duration::Duration};
use reifydb_testing::{assert::rows, db::TestDb, prelude::*, tempdir::temp_dir};

const TIMEOUT: Duration = Duration::from_seconds_const(30);

const LEFT_TABLE: &str = "CREATE TABLE m::l { id: int32, k: Option(int32), v: int32 }";

const RIGHT_TABLE: &str = "CREATE TABLE m::r { id: int32, k: Option(int32), v: int32 }";

const KEYED_RIGHT_TABLE: &str = "CREATE TABLE m::r { id: int32, k: int32, v: int32 } WITH { partition: { by: { k } } }";

const SESSION_VIEW: &str = "CREATE DEFERRED VIEW m::s { k: int32, n: int64, s: int64, lo: int32, hi: int32, f: int32, l: int32 } AS {
	FROM m::e | window session { n: math::count(id), s: math::sum(v), lo: math::min(v), hi: math::max(v), f: window::first_value(v), l: window::last_value(v) } with { gap: 10s, drop: 1h } by { k } }";

const ROLLING_VIEW: &str = "CREATE DEFERRED VIEW m::s { k: int32, n: int64, s: int64, lo: int32, hi: int32 } AS {
	FROM m::e | window rolling { n: math::count(id), s: math::sum(v), lo: math::min(v), hi: math::max(v) } with { duration: 20s, pane: 1s, drop: 1h } by { k } }";

const SLIDING_VIEW: &str = "CREATE DEFERRED VIEW m::s { k: int32, at: datetime, n: int64, s: int64, lo: int32, hi: int32 } AS {
	FROM m::e | window sliding { at: window::start(), n: math::count(id), s: math::sum(v), lo: math::min(v), hi: math::max(v) } with { duration: 20s, slide: 5s, drop: 1h } by { k } }";

struct Rng(u64);

impl Rng {
	fn next(&mut self) -> u64 {
		self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
		let mut z = self.0;
		z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
		z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
		z ^ (z >> 31)
	}

	fn below(&mut self, bound: u64) -> u64 {
		self.next() % bound
	}

	fn chance(&mut self, pct: u64) -> bool {
		self.below(100) < pct
	}
}

#[derive(Clone, Debug)]
struct Live {
	table: &'static str,
	id: u64,
	key: String,
	value: String,
}

struct Shape {
	ddl: &'static [&'static str],
	tables: &'static [&'static str],
	view: &'static str,
	oracle: &'static str,
	none_pct: u64,
	keys: u64,
	values: fn(&mut Rng) -> String,
	keyed: &'static [&'static str],
	defined: &'static [&'static str],
	spelled: &'static [&'static str],
	ordered: bool,
}

fn small_value(rng: &mut Rng) -> String {
	rng.below(100).to_string()
}

fn optional_value(rng: &mut Rng) -> String {
	match rng.chance(25) {
		true => "none".to_string(),
		false => (rng.below(21) as i64 - 10).to_string(),
	}
}

fn spell(shape: &Shape, key: u64) -> String {
	match shape.spelled.get(key as usize - 1) {
		Some(spelled) => spelled.to_string(),
		None => key.to_string(),
	}
}

fn draw_key(rng: &mut Rng, shape: &Shape, table: &str) -> String {
	let key = rng.below(shape.keys) + 1;
	match rng.chance(shape.none_pct) && !shape.defined.contains(&table) {
		true => "none".to_string(),
		false => spell(shape, key),
	}
}

fn insert_of(row: &Live) -> String {
	format!("INSERT m::{} [{{ id: {}, k: {}, v: {} }}]", row.table, row.id, row.key, row.value)
}

fn batches_of(seed: u64, shape: &Shape, steps: usize) -> Vec<String> {
	let mut rng = Rng(seed);
	let mut live: Vec<Live> = Vec::new();
	let mut next_id = 1u64;
	let mut batches = Vec::new();
	for _ in 0..steps {
		let mut statements = Vec::new();
		let mut touched: Vec<(&'static str, u64)> = Vec::new();
		for _ in 0..(1 + rng.below(6)) {
			let pick = rng.below(100);
			let again = rng.chance(30);
			let free: Vec<usize> = (0..live.len())
				.filter(|at| again || !touched.contains(&(live[*at].table, live[*at].id)))
				.collect();
			if pick < 40 || free.is_empty() {
				let table = shape.tables[rng.below(shape.tables.len() as u64) as usize];
				let key = match shape.keyed.contains(&table) {
					true => (rng.below(shape.keys) + 1).to_string(),
					false => draw_key(&mut rng, shape, table),
				};
				if shape.keyed.contains(&table)
					&& live.iter().any(|row| row.table == table && row.key == key)
				{
					continue;
				}
				let row = Live {
					table,
					id: next_id,
					key,
					value: (shape.values)(&mut rng),
				};
				next_id += 1;
				let mut inserted = vec![row];
				while !shape.keyed.contains(&table) && inserted.len() < 4 && rng.chance(30) {
					let twin = Live {
						table,
						id: next_id,
						key: match rng.chance(60) {
							true => inserted[0].key.clone(),
							false => draw_key(&mut rng, shape, table),
						},
						value: (shape.values)(&mut rng),
					};
					next_id += 1;
					inserted.push(twin);
				}
				let tuples: Vec<String> = inserted
					.iter()
					.map(|row| format!("{{ id: {}, k: {}, v: {} }}", row.id, row.key, row.value))
					.collect();
				statements.push(format!("INSERT m::{table} [{}]", tuples.join(", ")));
				for row in inserted {
					touched.push((row.table, row.id));
					live.push(row);
				}
				continue;
			}
			let at = free[rng.below(free.len() as u64) as usize];
			touched.push((live[at].table, live[at].id));
			if rng.chance(12) && live[at].key != "none" {
				let (table, key) = (live[at].table, live[at].key.clone());
				let fate = rng.below(3);
				let value = (shape.values)(&mut rng);
				let moved = draw_key(&mut rng, shape, table);
				let hit = |row: &Live| row.table == table && row.key == key;
				if fate == 0 {
					live.iter_mut()
						.filter(|row| hit(row))
						.for_each(|row| row.value = value.clone());
					statements.push(format!(
						"UPDATE m::{table} {{ v: {value} }} FILTER {{ k == {key} }}"
					));
				} else if fate == 1 && !shape.keyed.contains(&table) {
					live.iter_mut().filter(|row| hit(row)).for_each(|row| row.key = moved.clone());
					statements.push(format!(
						"UPDATE m::{table} {{ k: {moved} }} FILTER {{ k == {key} }}"
					));
				} else {
					live.retain(|row| !hit(row));
					statements.push(format!("DELETE m::{table} FILTER {{ k == {key} }}"));
				}
				continue;
			}
			if pick < 55 {
				live[at].value = (shape.values)(&mut rng);
				statements.push(format!(
					"UPDATE m::{} {{ v: {} }} FILTER {{ id == {} }}",
					live[at].table, live[at].value, live[at].id
				));
			} else if pick < 70 && !shape.keyed.contains(&live[at].table) {
				live[at].key = draw_key(&mut rng, shape, live[at].table);
				statements.push(format!(
					"UPDATE m::{} {{ k: {} }} FILTER {{ id == {} }}",
					live[at].table, live[at].key, live[at].id
				));
			} else if pick < 85 {
				let row = live.remove(at);
				statements.push(format!("DELETE m::{} FILTER {{ id == {} }}", row.table, row.id));
			} else {
				statements.push(format!(
					"DELETE m::{} FILTER {{ id == {} }}",
					live[at].table, live[at].id
				));
				if rng.chance(50) && !shape.keyed.contains(&live[at].table) {
					live[at].key = draw_key(&mut rng, shape, live[at].table);
				}
				if rng.chance(50) {
					live[at].value = (shape.values)(&mut rng);
				}
				statements.push(insert_of(&live[at]));
			}
		}
		if !statements.is_empty() {
			batches.push(statements.join("; "));
		}
	}
	batches
}

fn listed(db: &TestDb, rql: &str) -> Vec<String> {
	rows(&db.query(rql)).into_iter().map(|row| render(&row)).collect()
}

fn sorted(db: &TestDb, rql: &str) -> Vec<String> {
	let mut out = listed(db, rql);
	out.sort();
	out
}

fn render(row: &[(String, Value)]) -> String {
	row.iter().map(|(name, value)| format!("{name}={value}")).collect::<Vec<_>>().join(" ")
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Pace {
	EveryBatch,
	EveryThird,
	Reopened,
	Backfilled,
}

fn opened(pace: Pace, path: &Path) -> TestDb {
	let builder = TestDb::builder().running_clock().with_flow(|f| f);
	match pace {
		Pace::Reopened => builder.sqlite(SqliteConfig::new(path)),
		Pace::EveryBatch | Pace::EveryThird | Pace::Backfilled => builder.memory(),
	}
}

fn divergence(shape: &Shape, pace: Pace, batches: &[String]) -> Option<String> {
	let mut report = None;
	temp_dir(|dir| {
		let path = dir.join("view_model.reifydb");
		let mut db = opened(pace, &path);
		db.admin("CREATE NAMESPACE m");
		let late = |statement: &&&str| pace == Pace::Backfilled && statement.contains("DEFERRED VIEW");
		for statement in shape.ddl.iter().filter(|statement| !late(statement)) {
			db.admin(statement);
		}
		let backfill_at = batches.len() / 3;
		for (step, batch) in batches.iter().enumerate() {
			db.command(batch);
			if pace == Pace::Backfilled && step < backfill_at {
				continue;
			}
			if pace == Pace::Backfilled && step == backfill_at {
				for statement in shape.ddl.iter().filter(late) {
					db.admin(statement);
					db.await_all_flows_advancing(TIMEOUT);
				}
			}
			if pace == Pace::EveryThird && step % 3 != 2 && step + 1 != batches.len() {
				continue;
			}
			db.await_all_flows_advancing(TIMEOUT);
			if pace == Pace::Reopened && step % 5 == 4 {
				db.stop();
				drop(db);
				db = opened(pace, &path);
				db.await_all_flows_advancing(TIMEOUT);
			}
			let (view, oracle) = match shape.ordered {
				true => (listed(&db, shape.view), listed(&db, shape.oracle)),
				false => {
					let mut oracle: Vec<String> =
						shape.oracle.split(" ;; ").flat_map(|rql| sorted(&db, rql)).collect();
					oracle.sort();
					(sorted(&db, shape.view), oracle)
				}
			};
			if view != oracle {
				report = Some(format!(
					"{pace:?}, after batch {step} `{batch}`\n  view:     {view:#?}\n  expected: {oracle:#?}"
				));
				break;
			}
		}
		db.stop();
		Ok(())
	})
	.expect("the scratch directory is created and removed");
	report
}

fn minimised(shape: &Shape, pace: Pace, mut batches: Vec<String>) -> Vec<String> {
	let mut at = 0;
	while at < batches.len() {
		let mut shorter = batches.clone();
		shorter.remove(at);
		match divergence(shape, pace, &shorter) {
			Some(_) => batches = shorter,
			None => at += 1,
		}
	}
	let mut at = 0;
	while at < batches.len() {
		let statements: Vec<String> = batches[at].split("; ").map(str::to_string).collect();
		let mut cut = 0;
		let mut kept = statements.clone();
		while kept.len() > 1 && cut < kept.len() {
			let mut fewer = kept.clone();
			fewer.remove(cut);
			let mut shorter = batches.clone();
			shorter[at] = fewer.join("; ");
			match divergence(shape, pace, &shorter) {
				Some(_) => {
					kept = fewer;
					batches = shorter;
				}
				None => cut += 1,
			}
		}
		at += 1;
	}
	batches
}

fn assert_view_matches_recomputation(shape: &Shape, seeds: Range<u64>, steps: usize) {
	for seed in seeds {
		let batches = batches_of(seed, shape, steps);
		let paces: &[Pace] = match seed % 5 {
			0 => &[Pace::EveryBatch, Pace::EveryThird, Pace::Reopened],
			1 | 3 => &[Pace::EveryBatch, Pace::EveryThird, Pace::Backfilled],
			_ => &[Pace::EveryBatch],
		};
		for pace in paces {
			if divergence(shape, *pace, &batches).is_none() {
				continue;
			}
			let small = minimised(shape, *pace, batches.clone());
			let report = divergence(shape, *pace, &small).expect("a minimised sequence still diverges");
			panic!(
				"seed {seed}: the view left the recomputed query\nbatches:\n{}\n{report}",
				small.join("\n")
			);
		}
	}
}

fn float_value(rng: &mut Rng) -> String {
	["0.25", "0.5", "1.0", "-0.75", "1024.0", "3.5", "-2.25", "65536.125", "-1024.0", "0.0"][rng.below(10) as usize]
		.to_string()
}

fn huge_value(rng: &mut Rng) -> String {
	["9223372036854775807", "9223372036854775806", "1", "-9223372036854775807", "4611686018427387904", "-1"]
		[rng.below(6) as usize]
		.to_string()
}

#[test]
fn a_float_sum_view_equals_the_sum_recomputed_after_every_batch() {
	// Without exact retraction a float sum over exactly representable values keeps a removed row's share.
	let shape = float_sum_shape();
	assert_view_matches_recomputation(&shape, 0..20, 40);
}

fn float_sum_shape() -> Shape {
	Shape {
		ddl: &[
			"CREATE TABLE m::t { id: int32, k: Option(int32), v: float64 }",
			"CREATE DEFERRED VIEW m::a { k: Option(int32), s: Option(float64), mean: Option(float64) } AS {
				FROM m::t | aggregate { s: math::sum(v), mean: math::avg(v) } by { k } }",
		],
		tables: &["t"],
		view: "FROM m::a MAP { k, s, mean: cast(mean, float64) }",
		oracle: "FROM m::t | aggregate { s: math::sum(v), mean: math::avg(v) } by { k } | map { k, s, mean: cast(mean, float64) }",
		none_pct: 0,
		keys: 2,
		values: float_value,
		keyed: &[],
		defined: &[],
		spelled: &[],
		ordered: false,
	}
}

#[test]
fn an_integer_sum_view_near_the_type_limit_equals_the_sum_recomputed_after_every_batch() {
	// Without a wide accumulator a sum that overflowed once stays wrong after the overflowing row is removed.
	let shape = Shape {
		ddl: &[
			"CREATE TABLE m::t { id: int32, k: Option(int32), v: int64 }",
			"CREATE DEFERRED VIEW m::a { k: Option(int32), s: Option(int128), mean: Option(float64) } AS {
				FROM m::t | aggregate { s: math::sum(v), mean: math::avg(v) } by { k } }",
		],
		tables: &["t"],
		view: "FROM m::a MAP { k, s, mean: cast(mean, float64) }",
		oracle: "FROM m::t | aggregate { s: math::sum(v), mean: math::avg(v) } by { k } | map { k, s, mean: cast(mean, float64) }",
		none_pct: 0,
		keys: 2,
		values: huge_value,
		keyed: &[],
		defined: &[],
		spelled: &[],
		ordered: false,
	};
	assert_view_matches_recomputation(&shape, 0..20, 40);
}

#[test]
fn a_left_lookup_view_equals_the_left_join_recomputed_after_every_batch() {
	// Without re-emitting dependents a left row keeps the value of a looked-up row that was updated or removed.
	let shape = Shape {
		ddl: &[
			LEFT_TABLE,
			KEYED_RIGHT_TABLE,
			"CREATE DEFERRED VIEW m::j { lid: int32, k: Option(int32), lv: int32, rid: Option(int32), rv: Option(int32) } AS {
				FROM m::l | left lookup { from m::r } as r using (k, r.k) | map { lid: id, k: k, lv: v, rid: r_id, rv: r_v } }",
		],
		tables: &["l", "r"],
		view: "FROM m::j MAP { lid, k, lv, rid, rv }",
		oracle: "FROM m::l | left join { from m::r } as r using (k, r.k) | map { lid: id, k: k, lv: v, rid: r_id, rv: r_v }",
		none_pct: 15,
		keys: 4,
		values: small_value,
		keyed: &["r"],
		defined: &[],
		spelled: &[],
		ordered: false,
	};
	assert_view_matches_recomputation(&shape, 0..30, 50);
}

#[test]
fn an_inner_lookup_view_equals_the_inner_join_recomputed_after_every_batch() {
	// Without re-emitting dependents a left row stays published after the row it looked up was removed.
	let shape = Shape {
		ddl: &[
			LEFT_TABLE,
			KEYED_RIGHT_TABLE,
			"CREATE DEFERRED VIEW m::j { lid: int32, k: Option(int32), lv: int32, rid: int32, rv: int32 } AS {
				FROM m::l | inner lookup { from m::r } as r using (k, r.k) | map { lid: id, k: k, lv: v, rid: r_id, rv: r_v } }",
		],
		tables: &["l", "r"],
		view: "FROM m::j MAP { lid, k, lv, rid, rv }",
		oracle: "FROM m::l | inner join { from m::r } as r using (k, r.k) | map { lid: id, k: k, lv: v, rid: r_id, rv: r_v }",
		none_pct: 15,
		keys: 4,
		values: small_value,
		keyed: &["r"],
		defined: &[],
		spelled: &[],
		ordered: false,
	};
	assert_view_matches_recomputation(&shape, 0..30, 50);
}

#[test]
fn a_left_join_on_text_keys_equals_the_left_join_recomputed_after_every_batch() {
	// Without hashing exactly what equality compares two keys that differ only in case or emptiness would pair up.
	let shape = Shape {
		ddl: &[
			"CREATE TABLE m::l { id: int32, k: Option(utf8), v: int32 }",
			"CREATE TABLE m::r { id: int32, k: Option(utf8), v: int32 }",
			"CREATE DEFERRED VIEW m::j { lid: int32, k: Option(utf8), lv: int32, rid: Option(int32), rv: Option(int32) } AS {
				FROM m::l | left join { from m::r } as r using (k, r.k) | map { lid: id, k: k, lv: v, rid: r_id, rv: r_v } }",
		],
		tables: &["l", "r"],
		view: "FROM m::j MAP { lid, k, lv, rid, rv }",
		oracle: "FROM m::l | left join { from m::r } as r using (k, r.k) | map { lid: id, k: k, lv: v, rid: r_id, rv: r_v }",
		none_pct: 15,
		keys: 4,
		values: small_value,
		keyed: &[],
		defined: &[],
		spelled: &["'a'", "'A'", "''", "'a '"],
		ordered: false,
	};
	assert_view_matches_recomputation(&shape, 0..20, 40);
}

#[test]
fn a_left_join_on_float_keys_equals_the_left_join_recomputed_after_every_batch() {
	// Without one normal form for a float key a negative zero and a zero pair up in one engine and not the other.
	let shape = Shape {
		ddl: &[
			"CREATE TABLE m::l { id: int32, k: Option(float64), v: int32 }",
			"CREATE TABLE m::r { id: int32, k: Option(float64), v: int32 }",
			"CREATE DEFERRED VIEW m::j { lid: int32, lv: int32, rid: Option(int32), rv: Option(int32) } AS {
				FROM m::l | left join { from m::r } as r using (k, r.k) | map { lid: id, lv: v, rid: r_id, rv: r_v } }",
		],
		tables: &["l", "r"],
		view: "FROM m::j MAP { lid, lv, rid, rv }",
		oracle: "FROM m::l | left join { from m::r } as r using (k, r.k) | map { lid: id, lv: v, rid: r_id, rv: r_v }",
		none_pct: 15,
		keys: 3,
		values: small_value,
		keyed: &[],
		defined: &[],
		spelled: &["0.0", "-0.0", "1.5"],
		ordered: false,
	};
	assert_view_matches_recomputation(&shape, 0..20, 40);
}

#[test]
fn an_aggregate_grouped_by_a_float_equals_the_aggregate_recomputed_after_every_batch() {
	// Without one normal form for a float group a negative zero and a zero land in one group here and two there.
	let shape = Shape {
		ddl: &[
			"CREATE TABLE m::t { id: int32, k: Option(float64), v: int32 }",
			"CREATE DEFERRED VIEW m::a { n: int64, s: Option(int64) } AS {
				FROM m::t | aggregate { n: math::count(id), s: math::sum(v) } by { k } | map { n, s } }",
		],
		tables: &["t"],
		view: "FROM m::a MAP { n, s }",
		oracle: "FROM m::t | aggregate { n: math::count(id), s: math::sum(v) } by { k } | map { n, s }",
		none_pct: 15,
		keys: 3,
		values: small_value,
		keyed: &[],
		defined: &[],
		spelled: &["0.0", "-0.0", "1.5"],
		ordered: false,
	};
	assert_view_matches_recomputation(&shape, 0..20, 40);
}

#[test]
fn a_left_join_on_two_columns_equals_the_left_join_recomputed_after_every_batch() {
	// Without treating a half-none key as undefined a row with one none column would pair with its twin.
	let shape = Shape {
		ddl: &[
			"CREATE TABLE m::l { id: int32, k: Option(int32), v: Option(int32) }",
			"CREATE TABLE m::r { id: int32, k: Option(int32), v: Option(int32) }",
			"CREATE DEFERRED VIEW m::j { lid: int32, k: Option(int32), lv: Option(int32), rid: Option(int32) } AS {
				FROM m::l | left join { from m::r } as r using (k, r.k) and (v, r.v) | map { lid: id, k: k, lv: v, rid: r_id } }",
		],
		tables: &["l", "r"],
		view: "FROM m::j MAP { lid, k, lv, rid }",
		oracle: "FROM m::l | left join { from m::r } as r using (k, r.k) and (v, r.v) | map { lid: id, k: k, lv: v, rid: r_id }",
		none_pct: 20,
		keys: 2,
		values: tiny_optional_value,
		keyed: &[],
		defined: &[],
		spelled: &[],
		ordered: false,
	};
	assert_view_matches_recomputation(&shape, 0..20, 40);
}

fn tiny_optional_value(rng: &mut Rng) -> String {
	match rng.chance(25) {
		true => "none".to_string(),
		false => rng.below(2).to_string(),
	}
}

#[test]
fn a_union_view_equals_the_union_recomputed_after_every_batch() {
	// Without keeping the two inputs apart a row removed from one table takes its twin from the other with it.
	let shape = Shape {
		ddl: &[
			LEFT_TABLE,
			RIGHT_TABLE,
			"CREATE DEFERRED VIEW m::u { id: int32, k: Option(int32), v: int32 } AS { FROM m::l | union { FROM m::r } }",
		],
		tables: &["l", "r"],
		view: "FROM m::u",
		oracle: "FROM m::l ;; FROM m::r",
		none_pct: 15,
		keys: 3,
		values: small_value,
		keyed: &[],
		defined: &[],
		spelled: &[],
		ordered: false,
	};
	assert_view_matches_recomputation(&shape, 0..20, 40);
}

#[test]
fn an_aggregate_over_a_filter_equals_the_query_recomputed_after_every_batch() {
	// Without a retraction when the predicate flips a group keeps counting a row that no longer passes the filter.
	let shape = Shape {
		ddl: &[
			"CREATE TABLE m::t { id: int32, k: Option(int32), v: Option(int32) }",
			"CREATE DEFERRED VIEW m::a { k: Option(int32), n: int64, s: Option(int64), lo: Option(int32) } AS {
				FROM m::t | filter { v > 0 } | aggregate { n: math::count(id), s: math::sum(v), lo: math::min(v) } by { k } }",
		],
		tables: &["t"],
		view: "FROM m::a MAP { k, n, s, lo }",
		oracle: "FROM m::t | filter { v > 0 } | aggregate { n: math::count(id), s: math::sum(v), lo: math::min(v) } by { k } | map { k, n, s, lo }",
		none_pct: 15,
		keys: 3,
		values: optional_value,
		keyed: &[],
		defined: &[],
		spelled: &[],
		ordered: false,
	};
	assert_view_matches_recomputation(&shape, 0..30, 50);
}

#[test]
fn a_left_join_keyed_by_a_cast_left_expression_equals_the_left_join_recomputed_after_every_batch() {
	// Without re-evaluating the key expression on an update a row stays paired under the key it had before.
	let shape = Shape {
		ddl: &[
			LEFT_TABLE,
			RIGHT_TABLE,
			"CREATE DEFERRED VIEW m::j { lid: int32, lv: int32, rid: Option(int32), rv: Option(int32) } AS {
				FROM m::l | left join { from m::r } as r using (cast(k + v, int32), r.k) | map { lid: id, lv: v, rid: r_id, rv: r_v } }",
		],
		tables: &["l", "r"],
		view: "FROM m::j MAP { lid, lv, rid, rv }",
		oracle: "FROM m::l | left join { from m::r } as r using (cast(k + v, int32), r.k) | map { lid: id, lv: v, rid: r_id, rv: r_v }",
		none_pct: 15,
		keys: 3,
		values: tiny_value,
		keyed: &[],
		defined: &[],
		spelled: &[],
		ordered: false,
	};
	assert_view_matches_recomputation(&shape, 0..10, 30);
}

fn tiny_value(rng: &mut Rng) -> String {
	rng.below(3).to_string()
}

#[test]
fn a_sorted_view_lists_its_rows_in_the_order_the_sorted_query_lists_them() {
	// Without moving a row when its sort column changes the view keeps it at the position of its old value.
	let shape = Shape {
		ddl: &[
			"CREATE TABLE m::t { id: int32, k: Option(int32), v: Option(int32) }",
			"CREATE DEFERRED VIEW m::o { id: int32, k: Option(int32), v: Option(int32) } AS { FROM m::t | sort { v: DESC, id: ASC } }",
		],
		tables: &["t"],
		view: "FROM m::o MAP { id, k, v }",
		oracle: "FROM m::t | sort { v: DESC, id: ASC } | map { id, k, v }",
		none_pct: 15,
		keys: 3,
		values: optional_value,
		keyed: &[],
		defined: &[],
		spelled: &[],
		ordered: true,
	};
	assert_view_matches_recomputation(&shape, 0..20, 40);
}

#[derive(Clone, Debug)]
struct Event {
	id: u64,
	key: u64,
	second: u64,
	value: i64,
}

fn stamp(second: u64) -> String {
	format!("2026-01-01T00:{:02}:{:02}Z", second / 60, second % 60)
}

fn insert_event(event: &Event) -> String {
	format!(
		"INSERT m::e [{{ id: {}, k: {}, v: {}, ts: \"{}\" }}]",
		event.id,
		event.key,
		event.value,
		stamp(event.second)
	)
}

fn free_second(rng: &mut Rng, live: &[Event], span: u64) -> u64 {
	loop {
		let second = rng.below(span);
		if live.iter().all(|event| event.second != second) {
			return second;
		}
	}
}

fn event_batches(seed: u64, steps: usize, span: u64) -> Vec<String> {
	let mut rng = Rng(seed);
	let mut live: Vec<Event> = Vec::new();
	let mut next_id = 1u64;
	let mut batches = Vec::new();
	for _ in 0..steps {
		let mut statements = Vec::new();
		let mut touched: Vec<u64> = Vec::new();
		for _ in 0..(1 + rng.below(3)) {
			let pick = rng.below(100);
			let free: Vec<usize> = (0..live.len()).filter(|at| !touched.contains(&live[*at].id)).collect();
			if pick < 45 || free.is_empty() {
				let event = Event {
					id: next_id,
					key: 1 + rng.below(2),
					second: free_second(&mut rng, &live, span),
					value: rng.below(50) as i64,
				};
				next_id += 1;
				touched.push(event.id);
				statements.push(insert_event(&event));
				live.push(event);
				continue;
			}
			let at = free[rng.below(free.len() as u64) as usize];
			touched.push(live[at].id);
			if pick < 60 {
				live[at].value = rng.below(50) as i64;
				statements.push(format!(
					"UPDATE m::e {{ v: {} }} FILTER {{ id == {} }}",
					live[at].value, live[at].id
				));
			} else if pick < 70 {
				statements.push(format!("DELETE m::e FILTER {{ id == {} }}", live[at].id));
				live[at].second = free_second(&mut rng, &live, span);
				statements.push(insert_event(&live[at]));
			} else if pick < 75 {
				live[at].key = 1 + rng.below(2);
				statements.push(format!(
					"UPDATE m::e {{ k: {} }} FILTER {{ id == {} }}",
					live[at].key, live[at].id
				));
			} else {
				let event = live.remove(at);
				statements.push(format!("DELETE m::e FILTER {{ id == {} }}", event.id));
			}
		}
		batches.push(statements.join("; "));
	}
	batches
}

fn field(row: &[(String, Value)], name: &str) -> String {
	row.iter()
		.find(|(column, _)| column == name)
		.map(|(_, value)| value.to_string())
		.unwrap_or_else(|| panic!("the row has no column {name}"))
}

fn second_of(stamp: &str) -> u64 {
	let clock = stamp.split('T').nth(1).expect("a datetime renders a clock part");
	let part = |at: usize| -> u64 { clock[at..at + 2].parse().expect("a clock part is two digits") };
	part(0) * 3600 + part(3) * 60 + part(6)
}

fn stored_events(db: &TestDb) -> Vec<Event> {
	rows(&db.query("FROM m::e MAP { id, k, v, ts }"))
		.iter()
		.map(|row| Event {
			id: field(row, "id").parse().expect("id is a number"),
			key: field(row, "k").parse().expect("k is a number"),
			second: second_of(&field(row, "ts")),
			value: field(row, "v").parse().expect("v is a number"),
		})
		.collect()
}

fn sessions_of(live: &[Event], gap: u64) -> Vec<String> {
	let mut events = live.to_vec();
	events.sort_by_key(|event| (event.key, event.second, event.id));
	let mut out = Vec::new();
	let mut at = 0;
	while at < events.len() {
		let mut end = at + 1;
		while end < events.len()
			&& events[end].key == events[at].key
			&& events[end].second - events[end - 1].second < gap
		{
			end += 1;
		}
		let members = &events[at..end];
		let values: Vec<i64> = members.iter().map(|event| event.value).collect();
		out.push(format!(
			"k={} n={} s={} lo={} hi={} f={} l={}",
			members[0].key,
			members.len(),
			values.iter().sum::<i64>(),
			values.iter().min().expect("a session holds a row"),
			values.iter().max().expect("a session holds a row"),
			values[0],
			values[values.len() - 1],
		));
		at = end;
	}
	out.sort();
	out
}

#[derive(Clone, Copy, Debug)]
enum Window {
	Session,
	Sliding,
	Rolling,
}

fn newest_second(batch: &str) -> u64 {
	batch.split("ts: \"").skip(1).map(second_of).max().unwrap_or(0)
}

fn rolling_of(live: &[Event], newest: u64, size: u64) -> Vec<String> {
	let mut keys: Vec<u64> = live.iter().map(|event| event.key).collect();
	keys.sort();
	keys.dedup();
	let mut out = Vec::new();
	for key in keys {
		let values: Vec<i64> = live
			.iter()
			.filter(|event| event.key == key && event.second + size > newest)
			.map(|event| event.value)
			.collect();
		if let (Some(lo), Some(hi)) = (values.iter().min(), values.iter().max()) {
			out.push(format!(
				"k={key} n={} s={} lo={lo} hi={hi}",
				values.len(),
				values.iter().sum::<i64>()
			));
		}
	}
	out.sort();
	out
}

fn sliding_of(live: &[Event], size: i64, slide: i64) -> Vec<String> {
	let mut windows: Vec<(u64, i64)> = Vec::new();
	for event in live {
		let second = event.second as i64;
		let mut start = second - second % slide;
		while start + size > second {
			if !windows.contains(&(event.key, start)) {
				windows.push((event.key, start));
			}
			start -= slide;
		}
	}
	let mut out: Vec<String> = windows
		.into_iter()
		.map(|(key, start)| {
			let values: Vec<i64> = live
				.iter()
				.filter(|event| {
					event.key == key
						&& start <= event.second as i64 && (event.second as i64) < start + size
				})
				.map(|event| event.value)
				.collect();
			format!(
				"k={key} at={start} n={} s={} lo={} hi={}",
				values.len(),
				values.iter().sum::<i64>(),
				values.iter().min().expect("a window holds a row"),
				values.iter().max().expect("a window holds a row"),
			)
		})
		.collect();
	out.sort();
	out
}

fn signed_second_of(stamp: &str) -> i64 {
	let second = second_of(stamp) as i64;
	match stamp.starts_with("2025-12-31") {
		true => second - 86_400,
		false => second,
	}
}

fn sliding_view(db: &TestDb) -> Vec<String> {
	let mut out: Vec<String> = rows(&db.query("FROM m::s MAP { k, at, n, s, lo, hi }"))
		.iter()
		.map(|row| {
			format!(
				"k={} at={} n={} s={} lo={} hi={}",
				field(row, "k"),
				signed_second_of(&field(row, "at")),
				field(row, "n"),
				field(row, "s"),
				field(row, "lo"),
				field(row, "hi"),
			)
		})
		.collect();
	out.sort();
	out
}

fn window_divergence(kind: Window, pace: Pace, batches: &[String]) -> Option<String> {
	let mut report = None;
	temp_dir(|dir| {
		let path = dir.join("view_model.reifydb");
		let mut db = opened(pace, &path);
		db.admin("CREATE NAMESPACE m");
		db.admin("CREATE TABLE m::e { id: int32, k: int32, v: int32, ts: datetime } WITH { time: event(ts) }");
		let view = match kind {
			Window::Sliding => SLIDING_VIEW,
			Window::Session => SESSION_VIEW,
			Window::Rolling => ROLLING_VIEW,
		};
		if pace != Pace::Backfilled {
			db.admin(view);
		}
		let backfill_at = batches.len() / 3;
		let mut newest = 0;
		for (step, batch) in batches.iter().enumerate() {
			db.command(batch);
			newest = newest.max(newest_second(batch));
			if pace == Pace::Backfilled && step < backfill_at {
				continue;
			}
			if pace == Pace::Backfilled && step == backfill_at {
				db.admin(view);
				newest = stored_events(&db).iter().map(|event| event.second).max().unwrap_or(0);
			}
			db.await_all_flows_advancing(TIMEOUT);
			if pace == Pace::Reopened && step % 5 == 4 {
				db.stop();
				drop(db);
				db = opened(pace, &path);
				db.await_all_flows_advancing(TIMEOUT);
			}
			let (view, model) = match kind {
				Window::Sliding => (sliding_view(&db), sliding_of(&stored_events(&db), 20, 5)),
				Window::Session => (
					sorted(&db, "FROM m::s MAP { k, n, s, lo, hi, f, l }"),
					sessions_of(&stored_events(&db), 10),
				),
				Window::Rolling => (
					sorted(&db, "FROM m::s MAP { k, n, s, lo, hi }"),
					rolling_of(&stored_events(&db), newest, 20),
				),
			};
			if view != model {
				report = Some(format!(
					"{pace:?}, after batch {step} `{batch}`\n  view:     {view:#?}\n  expected: {model:#?}"
				));
				break;
			}
		}
		db.stop();
		Ok(())
	})
	.expect("the scratch directory is created and removed");
	report
}

fn assert_window_view_matches_recomputation(kind: Window, seeds: Range<u64>, steps: usize, span: u64) {
	for seed in seeds {
		let paces: &[Pace] = match seed % 5 {
			0 => &[Pace::EveryBatch, Pace::Reopened],
			1 | 3 => &[Pace::EveryBatch, Pace::Backfilled],
			_ => &[Pace::EveryBatch],
		};
		for pace in paces {
			let mut batches = event_batches(seed, steps, span);
			if window_divergence(kind, *pace, &batches).is_none() {
				continue;
			}
			let mut at = 0;
			while at < batches.len() {
				let mut shorter = batches.clone();
				shorter.remove(at);
				match window_divergence(kind, *pace, &shorter) {
					Some(_) => batches = shorter,
					None => at += 1,
				}
			}
			let report =
				window_divergence(kind, *pace, &batches).expect("a minimised sequence still diverges");
			panic!(
				"seed {seed}: the window view left the recomputed windows\nbatches:\n{}\n{report}",
				batches.join("\n")
			);
		}
	}
}

#[test]
fn a_session_window_view_equals_the_sessions_recomputed_after_every_batch() {
	// Without moving members on a merge or a split a session keeps rows that a late or a removed row cut away.
	assert_window_view_matches_recomputation(Window::Session, 0..40, 40, 60);
}

#[test]
fn a_sliding_window_view_equals_the_windows_recomputed_after_every_batch() {
	// Without retracting a row from every window it falls in a removed row stays counted in the overlapping ones.
	assert_window_view_matches_recomputation(Window::Sliding, 0..40, 40, 60);
}

#[test]
fn a_point_in_time_lookup_reads_the_looked_up_row_at_the_left_rows_own_commit() {
	// Without reading at the left row's commit version a lookup that never re-emits shows a value from another
	// time.
	let db = TestDb::builder().running_clock().with_flow(|f| f).memory();
	db.admin("CREATE NAMESPACE m");
	db.admin("CREATE TABLE m::l { id: int32, k: int32, v: int32 }");
	db.admin("CREATE TABLE m::r { id: int32, k: int32, v: int32 } WITH { partition: { by: { k } } }");
	db.admin("CREATE DEFERRED VIEW m::j { lid: int32, lv: int32, rv: Option(int32) } AS {
		FROM m::l | left lookup { from m::r } as r using (k, r.k) with { emit: false } | map { lid: id, lv: v, rv: r_v } }");
	let steps: &[(&str, &[&str])] = &[
		("INSERT m::r [{ id: 100, k: 1, v: 10 }]", &[]),
		(
			"INSERT m::l [{ id: 1, k: 1, v: 0 }]; UPDATE m::r { v: 20 } FILTER { id == 100 }",
			&["lid=1 lv=0 rv=20"],
		),
		(
			"UPDATE m::r { v: 21 } FILTER { id == 100 }; INSERT m::l [{ id: 2, k: 1, v: 0 }]",
			&["lid=1 lv=0 rv=20", "lid=2 lv=0 rv=21"],
		),
		("UPDATE m::r { v: 30 } FILTER { id == 100 }", &["lid=1 lv=0 rv=20", "lid=2 lv=0 rv=21"]),
		("UPDATE m::l { v: 1 } FILTER { id == 1 }", &["lid=1 lv=1 rv=30", "lid=2 lv=0 rv=21"]),
		(
			"INSERT m::l [{ id: 3, k: 2, v: 0 }]",
			&["lid=1 lv=1 rv=30", "lid=2 lv=0 rv=21", "lid=3 lv=0 rv=none"],
		),
		(
			"INSERT m::r [{ id: 200, k: 2, v: 50 }]",
			&["lid=1 lv=1 rv=30", "lid=2 lv=0 rv=21", "lid=3 lv=0 rv=none"],
		),
		("DELETE m::r FILTER { id == 100 }", &["lid=1 lv=1 rv=30", "lid=2 lv=0 rv=21", "lid=3 lv=0 rv=none"]),
		(
			"UPDATE m::l { v: 2 } FILTER { id == 2 }",
			&["lid=1 lv=1 rv=30", "lid=2 lv=2 rv=none", "lid=3 lv=0 rv=none"],
		),
		("DELETE m::l FILTER { id == 1 }", &["lid=2 lv=2 rv=none", "lid=3 lv=0 rv=none"]),
		("DELETE m::l FILTER { id == 2 }; DELETE m::l FILTER { id == 3 }", &[]),
	];
	for (statement, expected) in steps {
		db.command(statement);
		db.await_all_flows_advancing(TIMEOUT);
		assert_eq!(sorted(&db, "FROM m::j MAP { lid, lv, rv }"), *expected, "after `{statement}`");
	}
}

#[test]
fn a_rolling_window_view_equals_the_trailing_window_recomputed_after_every_batch() {
	// Without evicting on the newest event time a group keeps rows that fell out of the trailing duration.
	assert_window_view_matches_recomputation(Window::Rolling, 0..40, 40, 60);
}

mod slow_tests {
	use super::*;

	#[test]
	fn an_aggregate_over_a_left_join_view_equals_the_query_recomputed_after_every_batch() {
		// Without retracting the none-padded row into the aggregate a key counts a left row twice once its
		// match appears.
		let shape = Shape {
		ddl: &[
			LEFT_TABLE,
			RIGHT_TABLE,
			"CREATE DEFERRED VIEW m::a { k: Option(int32), n: int64, c: int64, s: Option(int64), hi: Option(int32) } AS {
				FROM m::l | left join { from m::r } as r using (k, r.k)
				| aggregate { n: math::count(id), c: math::count(r_id), s: math::sum(r_v), hi: math::max(r_v) } by { k } }",
		],
		tables: &["l", "r"],
		view: "FROM m::a MAP { k, n, c, s, hi }",
		oracle: "FROM m::l | left join { from m::r } as r using (k, r.k) | aggregate { n: math::count(id), c: math::count(r_id), s: math::sum(r_v), hi: math::max(r_v) } by { k } | map { k, n, c, s, hi }",
		none_pct: 15,
		keys: 3,
		values: small_value,
		keyed: &[],
		defined: &[],
		spelled: &[],
		ordered: false,
	};
		assert_view_matches_recomputation(&shape, 0..30, 50);
	}

	#[test]
	fn a_join_reading_an_aggregate_view_equals_the_query_recomputed_after_every_batch() {
		// Without the upstream view's updates reaching the join as retractions the joined row keeps a stale
		// aggregate.
		let shape = Shape {
		ddl: &[
			LEFT_TABLE,
			RIGHT_TABLE,
			"CREATE DEFERRED VIEW m::a { k: Option(int32), hi: int32, n: int64 } AS {
				FROM m::r | aggregate { hi: math::max(v), n: math::count(id) } by { k } }",
			"CREATE DEFERRED VIEW m::j { lid: int32, k: Option(int32), lv: int32, hi: Option(int32), n: Option(int64) } AS {
				FROM m::l | left join { from m::a } as a using (k, a.k) | map { lid: id, k: k, lv: v, hi: a_hi, n: a_n } }",
		],
		tables: &["l", "r"],
		view: "FROM m::j MAP { lid, k, lv, hi, n }",
		oracle: "FROM m::l | left join { from m::r | aggregate { hi: math::max(v), n: math::count(id) } by { k } } as a using (k, a.k) | map { lid: id, k: k, lv: v, hi: a_hi, n: a_n }",
		none_pct: 15,
		keys: 3,
		values: small_value,
		keyed: &[],
		defined: &[],
		spelled: &[],
		ordered: false,
	};
		assert_view_matches_recomputation(&shape, 0..30, 50);
	}

	#[test]
	fn a_left_lookup_into_an_aggregate_view_equals_the_query_recomputed_after_every_batch() {
		// Without re-emitting on the looked-up view's own changes a left row keeps the aggregate of an older
		// version.
		let shape = Shape {
		ddl: &[
			LEFT_TABLE,
			"CREATE TABLE m::r { id: int32, k: int32, v: int32 }",
			"CREATE DEFERRED VIEW m::a { k: int32, hi: int32, n: int64 } WITH { partition: { by: { k } } } AS {
				FROM m::r | aggregate { hi: math::max(v), n: math::count(id) } by { k } }",
			"CREATE DEFERRED VIEW m::j { lid: int32, k: Option(int32), lv: int32, hi: Option(int32), n: Option(int64) } AS {
				FROM m::l | left lookup { from m::a } as a using (k, a.k) | map { lid: id, k: k, lv: v, hi: a_hi, n: a_n } }",
		],
		tables: &["l", "r"],
		view: "FROM m::j MAP { lid, k, lv, hi, n }",
		oracle: "FROM m::l | left join { from m::r | aggregate { hi: math::max(v), n: math::count(id) } by { k } } as a using (k, a.k) | map { lid: id, k: k, lv: v, hi: a_hi, n: a_n }",
		none_pct: 15,
		keys: 3,
		values: small_value,
		keyed: &[],
		defined: &["r"],
		spelled: &[],
		ordered: false,
	};
		assert_view_matches_recomputation(&shape, 0..30, 50);
	}

	#[test]
	fn a_distinct_over_an_inner_join_view_equals_the_query_recomputed_after_every_batch() {
		// Without a count per joined value a value shared by two pairs leaves the view when only one pair is
		// retracted.
		let shape = Shape {
			ddl: &[
				LEFT_TABLE,
				RIGHT_TABLE,
				"CREATE DEFERRED VIEW m::d { k: Option(int32), rv: int32 } AS {
				FROM m::l | inner join { from m::r } as r using (k, r.k) | map { k: k, rv: r_v } | distinct { k, rv } }",
			],
			tables: &["l", "r"],
			view: "FROM m::d MAP { k, rv }",
			oracle: "FROM m::l | inner join { from m::r } as r using (k, r.k) | map { k: k, rv: r_v } | distinct { k, rv }",
			none_pct: 15,
			keys: 3,
			values: small_value,
			keyed: &[],
			defined: &[],
			spelled: &[],
			ordered: false,
		};
		assert_view_matches_recomputation(&shape, 0..30, 50);
	}

	#[test]
	fn a_filter_and_map_view_equals_the_query_recomputed_after_every_batch() {
		// Without turning a predicate flip into an insert or a remove the row stays in or out of the view
		// forever.
		let shape = Shape {
			ddl: &[
				"CREATE TABLE m::t { id: int32, k: Option(int32), v: Option(int32) }",
				"CREATE DEFERRED VIEW m::f { id: int32, twice: Option(int32) } AS { FROM m::t | filter { v > 0 or k == 2 } | map { id: id, twice: v * 2 } }",
			],
			tables: &["t"],
			view: "FROM m::f MAP { id, twice }",
			oracle: "FROM m::t | filter { v > 0 or k == 2 } | map { id: id, twice: v * 2 }",
			none_pct: 15,
			keys: 3,
			values: optional_value,
			keyed: &[],
			defined: &[],
			spelled: &[],
			ordered: false,
		};
		assert_view_matches_recomputation(&shape, 0..40, 60);
	}

	#[test]
	fn a_distinct_view_equals_the_distinct_recomputed_after_every_batch() {
		// Without a count per value the first remove of a duplicated value withdraws it while a twin row still
		// holds it.
		let shape = Shape {
			ddl: &[
				"CREATE TABLE m::t { id: int32, k: Option(int32), v: Option(int32) }",
				"CREATE DEFERRED VIEW m::d { k: Option(int32), v: Option(int32) } AS { FROM m::t | map { k, v } | distinct { k, v } }",
			],
			tables: &["t"],
			view: "FROM m::d MAP { k, v }",
			oracle: "FROM m::t | map { k, v } | distinct { k, v }",
			none_pct: 15,
			keys: 3,
			values: optional_value,
			keyed: &[],
			defined: &[],
			spelled: &[],
			ordered: false,
		};
		assert_view_matches_recomputation(&shape, 0..40, 60);
	}

	#[test]
	fn a_self_join_view_equals_the_self_join_recomputed_after_every_batch() {
		// Without applying one change to both sides of a self join a row never pairs with itself or pairs
		// twice.
		let shape = Shape {
			ddl: &[
				LEFT_TABLE,
				"CREATE DEFERRED VIEW m::j { a: int32, b: int32, k: Option(int32) } AS {
				FROM m::l | inner join { from m::l } as o using (k, o.k) | map { a: id, b: o_id, k: k } }",
			],
			tables: &["l"],
			view: "FROM m::j MAP { a, b, k }",
			oracle: "FROM m::l | inner join { from m::l } as o using (k, o.k) | map { a: id, b: o_id, k: k }",
			none_pct: 15,
			keys: 3,
			values: small_value,
			keyed: &[],
			defined: &[],
			spelled: &[],
			ordered: false,
		};
		assert_view_matches_recomputation(&shape, 0..30, 40);
	}

	#[test]
	fn an_aggregate_view_equals_the_aggregate_recomputed_after_every_batch() {
		// Without exact retraction a group keeps a removed extreme, a stale sum, or a row for a key that holds
		// no rows.
		let shape = Shape {
		ddl: &[
			"CREATE TABLE m::t { id: int32, k: Option(int32), v: Option(int32) }",
			"CREATE DEFERRED VIEW m::a { k: Option(int32), n: int64, c: int64, s: Option(int64), lo: Option(int32), hi: Option(int32), mean: Option(float64) } AS {
				FROM m::t | aggregate { n: math::count(id), c: math::count(v), s: math::sum(v), lo: math::min(v), hi: math::max(v), mean: math::avg(v) } by { k } }",
		],
		tables: &["t"],
		view: "FROM m::a MAP { k, n, c, s, lo, hi, mean: cast(mean, float64) }",
		oracle: "FROM m::t | aggregate { n: math::count(id), c: math::count(v), s: math::sum(v), lo: math::min(v), hi: math::max(v), mean: math::avg(v) } by { k } | map { k, n, c, s, lo, hi, mean: cast(mean, float64) }",
		none_pct: 15,
		keys: 3,
		values: optional_value,
		keyed: &[],
		defined: &[],
		spelled: &[],
		ordered: false,
	};
		assert_view_matches_recomputation(&shape, 0..40, 60);
	}

	#[test]
	fn an_inner_join_view_equals_the_inner_join_recomputed_after_every_batch() {
		// Without exact retraction a pair outlives the row that left its key, or a many-to-many pair is
		// published twice.
		let shape = Shape {
		ddl: &[
			LEFT_TABLE,
			RIGHT_TABLE,
			"CREATE DEFERRED VIEW m::j { lid: int32, k: Option(int32), lv: int32, rid: int32, rv: int32 } AS {
				FROM m::l | inner join { from m::r } as r using (k, r.k) | map { lid: id, k: k, lv: v, rid: r_id, rv: r_v } }",
		],
		tables: &["l", "r"],
		view: "FROM m::j MAP { lid, k, lv, rid, rv }",
		oracle: "FROM m::l | inner join { from m::r } as r using (k, r.k) | map { lid: id, k: k, lv: v, rid: r_id, rv: r_v }",
		none_pct: 15,
		keys: 3,
		values: small_value,
		keyed: &[],
		defined: &[],
		spelled: &[],
		ordered: false,
	};
		assert_view_matches_recomputation(&shape, 0..40, 60);
	}

	#[test]
	fn a_left_join_view_equals_the_left_join_recomputed_after_every_batch() {
		// Without exact retraction a left row keeps a stale match or a second none-padded row after its partner
		// moves.
		let shape = Shape {
		ddl: &[
			LEFT_TABLE,
			RIGHT_TABLE,
			"CREATE DEFERRED VIEW m::j { lid: int32, k: Option(int32), lv: int32, rid: Option(int32), rv: Option(int32) } AS {
				FROM m::l | left join { from m::r } as r using (k, r.k) | map { lid: id, k: k, lv: v, rid: r_id, rv: r_v } }",
		],
		tables: &["l", "r"],
		view: "FROM m::j MAP { lid, k, lv, rid, rv }",
		oracle: "FROM m::l | left join { from m::r } as r using (k, r.k) | map { lid: id, k: k, lv: v, rid: r_id, rv: r_v }",
		none_pct: 15,
		keys: 3,
		values: small_value,
		keyed: &[],
		defined: &[],
		spelled: &[],
		ordered: false,
	};
		assert_view_matches_recomputation(&shape, 0..40, 60);
	}
}
