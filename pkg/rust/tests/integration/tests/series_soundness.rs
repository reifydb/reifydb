// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::VecDeque, path::Path, thread};

use reifydb::value::{params::Params, value::identity::IdentityId};
use reifydb_testing::{assert::rows, db::TestDb, prelude::*, tempdir::temp_dir};

const PARTITIONS: [&str; 3] = ["a", "b", "c"];

struct Lcg(u64);

impl Lcg {
	fn next(&mut self, below: u64) -> u64 {
		// The high bits must be used, otherwise the low bits of this generator repeat with a short period.
		self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
		(self.0 >> 33) % below
	}
}

fn table(db: &TestDb, rql: &str, columns: &[&str]) -> Vec<Vec<String>> {
	// Cells are compared as text, so a test never depends on the integer width a query picks.
	rows(&db.query(rql))
		.into_iter()
		.map(|row| {
			columns.iter()
				.map(|name| {
					let cell = row.iter().find(|(column, _)| column == name);
					cell.unwrap_or_else(|| panic!("{rql}: no column {name}")).1.to_string()
				})
				.collect()
		})
		.collect()
}

fn sorted(mut found: Vec<Vec<String>>) -> Vec<Vec<String>> {
	found.sort();
	found
}

fn open(path: &Path) -> TestDb {
	TestDb::builder().running_clock().sqlite_at(path)
}

#[derive(Clone, PartialEq)]
struct SeriesRow {
	k: u64,
	p: &'static str,
	id: u64,
	v: i64,
}

fn series_model_rows(model: &[SeriesRow], keep: impl Fn(&SeriesRow) -> bool) -> Vec<Vec<String>> {
	sorted(model
		.iter()
		.filter(|row| keep(row))
		.map(|row| vec![row.k.to_string(), row.p.to_string(), row.id.to_string(), row.v.to_string()])
		.collect())
}

fn assert_series_equals_model(db: &TestDb, model: &[SeriesRow], rng: &mut Lcg, step: &str) {
	let columns = ["k", "p", "id", "v"];
	assert_eq!(sorted(table(db, "from t::s", &columns)), series_model_rows(model, |_| true), "{step}: full scan");
	let low = rng.next(40);
	let high = low + rng.next(12);
	let p = PARTITIONS[rng.next(3) as usize];
	let checks: Vec<(String, Box<dyn Fn(&SeriesRow) -> bool>)> = vec![
		(format!("k >= {low} and k < {high}"), Box::new(move |row| row.k >= low && row.k < high)),
		(format!("k > {low} and k <= {high}"), Box::new(move |row| row.k > low && row.k <= high)),
		(format!("{low} < k"), Box::new(move |row| low < row.k)),
		(format!("{high} > k"), Box::new(move |row| high > row.k)),
		(format!("k == {low}"), Box::new(move |row| row.k == low)),
		(format!("p == '{p}'"), Box::new(move |row| row.p == p)),
		(format!("p == '{p}' and k <= {high}"), Box::new(move |row| row.p == p && row.k <= high)),
		(format!("p != '{p}' and k > {low}"), Box::new(move |row| row.p != p && row.k > low)),
		(format!("k == {low} or p == '{p}'"), Box::new(move |row| row.k == low || row.p == p)),
	];
	for (filter, keep) in checks {
		let found = sorted(table(db, &format!("from t::s filter {{ {filter} }}"), &columns));
		assert_eq!(found, series_model_rows(model, keep), "{step}: filter {filter}");
	}
}

fn run_series_model(partitioned: bool, seed: u64) {
	temp_dir(|dir| {
		let path = dir.join(format!("series_model_{partitioned}_{seed}.reifydb"));
		let mut db = open(&path);
		db.admin("create namespace t");
		db.admin(match partitioned {
			true => {
				"create series t::s { k: uint64, p: utf8, id: uint64, v: int64 } with { key: k, partition: { by: { p } } }"
			}
			false => "create series t::s { k: uint64, p: utf8, id: uint64, v: int64 } with { key: k }",
		});
		let mut rng = Lcg(seed);
		let mut model: Vec<SeriesRow> = Vec::new();
		let mut next_id = 0;
		for step in 0..90 {
			let what = match rng.next(10) {
				0..=4 => {
					let count = 1 + rng.next(6);
					let mut batch = Vec::new();
					for _ in 0..count {
						next_id += 1;
						let row = SeriesRow {
							k: rng.next(40),
							p: PARTITIONS[rng.next(3) as usize],
							id: next_id,
							v: rng.next(1000) as i64 - 500,
						};
						batch.push(format!(
							"{{ k: {}, p: '{}', id: {}, v: {} }}",
							row.k, row.p, row.id, row.v
						));
						model.push(row);
					}
					db.command(&format!("insert t::s [{}]", batch.join(", ")));
					format!("insert of {count}")
				}
				5..=6 => {
					let k = rng.next(40);
					let v = rng.next(1000) as i64;
					db.command(&format!("update t::s {{ v: {v} }} filter {{ k == {k} }}"));
					model.iter_mut().filter(|row| row.k == k).for_each(|row| row.v = v);
					format!("update of key {k}")
				}
				7 => {
					let low = rng.next(40);
					let p = PARTITIONS[rng.next(3) as usize];
					db.command(&format!(
						"update t::s {{ v: v + 1 }} filter {{ k >= {low} and k < {} and p == '{p}' }}",
						low + 5
					));
					let hit = |row: &&mut SeriesRow| row.k >= low && row.k < low + 5 && row.p == p;
					model.iter_mut().filter(hit).for_each(|row| row.v += 1);
					format!("update of keys from {low} in {p}")
				}
				8 => {
					let k = rng.next(40);
					db.command(&format!("delete t::s filter {{ k == {k} }}"));
					model.retain(|row| row.k != k);
					format!("delete of key {k}")
				}
				_ => {
					let low = rng.next(40);
					let odd = rng.next(2);
					db.command(&format!(
						"delete t::s filter {{ k > {low} and k <= {} and id % 2 == {odd} }}",
						low + 4
					));
					model.retain(|row| !(row.k > low && row.k <= low + 4 && row.id % 2 == odd));
					format!("delete of half the keys after {low}")
				}
			};
			let step_name = format!("seed {seed} step {step} ({what})");
			assert_series_equals_model(&db, &model, &mut rng, &step_name);
			if step % 15 == 14 {
				db.stop();
				drop(db);
				db = open(&path);
				assert_series_equals_model(
					&db,
					&model,
					&mut rng,
					&format!("{step_name} after restart"),
				);
			}
		}
		db.stop();
		Ok(())
	})
	.unwrap();
}

#[test]
fn a_series_scan_equals_a_model_of_random_writes_at_every_step_and_after_every_restart() {
	// Without one row per insert and exact key ranges, duplicate or out of order keys lose or repeat rows.
	for seed in [1, 2, 3] {
		run_series_model(false, seed);
	}
}

#[test]
fn a_partitioned_series_scan_equals_a_model_of_random_writes_at_every_step_and_after_every_restart() {
	// Without partition pruning equal to the unpruned filter, a row is read from the wrong partition or not at all.
	for seed in [4, 5, 6] {
		run_series_model(true, seed);
	}
}

#[test]
fn series_key_ranges_are_exact_next_to_two_to_the_53_and_at_the_ends_of_the_integer_range() {
	// With a key bound passed through a float, 9007199254740993 would fold into 9007199254740992.
	let db = TestDb::builder().running_clock().memory();
	db.admin("create namespace t");
	db.admin("create series t::s { k: int64, v: int32 } with { key: k }");
	db.admin("create series t::u { k: uint64, v: int32 } with { key: k }");
	db.command(
		"insert t::s [{ k: 9223372036854775807, v: 1 }, { k: 9007199254740993, v: 2 }, { k: 9007199254740992, v: 3 }, { k: 0, v: 4 }]",
	);
	db.command(
		"insert t::u [{ k: 18446744073709551615, v: 1 }, { k: 18446744073709551614, v: 2 }, { k: 0, v: 3 }]",
	);
	let v = |rql: &str| sorted(table(&db, rql, &["v"])).concat();

	assert_eq!(v("from t::s filter { k > 9007199254740992 }"), ["1", "2"]);
	assert_eq!(v("from t::s filter { k == 9007199254740993 }"), ["2"]);
	assert_eq!(v("from t::s filter { k < 9007199254740993 }"), ["3", "4"]);
	assert_eq!(v("from t::s filter { k >= 9223372036854775807 }"), ["1"]);
	assert!(v("from t::s filter { k > 9223372036854775807 }").is_empty());
	assert_eq!(v("from t::s filter { k < 9223372036854775808 }"), ["1", "2", "3", "4"]);
	assert_eq!(v("from t::s filter { k > -1 }"), ["1", "2", "3", "4"]);
	assert_eq!(v("from t::u filter { k >= 18446744073709551615 }"), ["1"]);
	assert_eq!(v("from t::u filter { k > 18446744073709551614 }"), ["1"]);
	assert_eq!(v("from t::u filter { k < 18446744073709551615 }"), ["2", "3"]);
	assert!(v("from t::u filter { k > 18446744073709551615 }").is_empty());
	assert_eq!(v("from t::u filter { k < 18446744073709551616 }"), ["1", "2", "3"]);
	assert!(v("from t::u filter { k < 0 }").is_empty());

	assert_eq!(
		db.try_command("insert t::s [{ k: -1, v: 9 }]").map(|_| ()).map_err(|e| e.code.clone()),
		Err("SERIES_001".to_string())
	);
	db.command("delete t::s filter { k >= 9007199254740993 and k < 9223372036854775807 }");
	assert_eq!(v("from t::s"), ["1", "3", "4"]);
	db.command("delete t::u filter { k > 18446744073709551614 }");
	assert_eq!(v("from t::u"), ["2", "3"]);
}

#[test]
fn key_and_partition_columns_refuse_an_update_and_leave_every_row_in_place() {
	// A changed key or partition value without a moved row leaves the row under an address that no longer matches
	// it.
	let db = TestDb::builder().running_clock().memory();
	db.admin("create namespace t");
	db.admin("create series t::s { k: int64, p: utf8, v: int32 } with { key: k, partition: { by: { p } } }");
	db.admin("create table t::pt { id: int64, p: utf8 } with { partition: { by: { p } } }");
	db.admin("create ringbuffer t::r { id: int32, p: utf8 } with { capacity: 2, partition: { by: { p } } }");
	db.command("insert t::s [{ k: 1, p: 'a', v: 1 }, { k: 1, p: 'b', v: 2 }, { k: 2, p: 'a', v: 3 }]");
	db.command("insert t::pt [{ id: 1, p: 'a' }, { id: 2, p: 'b' }, { id: 3, p: 'a' }]");
	db.command("insert t::r [{ id: 1, p: 'a' }, { id: 2, p: 'b' }, { id: 3, p: 'a' }]");
	let code = |rql: &str| db.try_command(rql).map(|_| ()).map_err(|e| e.code.clone());

	assert_eq!(code("update t::s { k: 4 } filter { v == 3 }"), Err("UPDATE_005".to_string()));
	assert_eq!(code("update t::s { p: 'b' } filter { v == 3 }"), Err("PART_002".to_string()));
	assert_eq!(code("update t::pt { p: 'b' } filter { id == 1 }"), Err("PART_002".to_string()));
	assert_eq!(code("update t::r { p: 'b' } filter { id == 1 }"), Err("PART_002".to_string()));

	assert_eq!(sorted(table(&db, "from t::s filter { p == 'a' }", &["v"])).concat(), ["1", "3"]);
	assert_eq!(sorted(table(&db, "from t::s filter { p == 'b' }", &["v"])).concat(), ["2"]);
	assert_eq!(sorted(table(&db, "from t::pt filter { p == 'a' }", &["id"])).concat(), ["1", "3"]);
	assert_eq!(sorted(table(&db, "from t::pt filter { p == 'b' }", &["id"])).concat(), ["2"]);
	assert_eq!(sorted(table(&db, "from t::r filter { p == 'a' }", &["id"])).concat(), ["1", "3"]);
	assert_eq!(sorted(table(&db, "from t::r filter { p == 'b' }", &["id"])).concat(), ["2"]);
}

type RingModel = Vec<(&'static str, VecDeque<(u64, i64)>)>;

fn assert_ring_equals_model(db: &TestDb, model: &RingModel, partitioned: bool, step: &str) {
	let all: Vec<Vec<String>> = model
		.iter()
		.flat_map(|(p, ring)| ring.iter().map(|(id, v)| vec![id.to_string(), p.to_string(), v.to_string()]))
		.collect();
	assert_eq!(sorted(table(db, "from t::r", &["id", "p", "v"])), sorted(all), "{step}: full scan");
	for (p, ring) in model {
		if !partitioned {
			let order: Vec<String> = table(db, "from t::r", &["id"]).concat();
			let want: Vec<String> = ring.iter().rev().map(|(id, _)| id.to_string()).collect();
			assert_eq!(order, want, "{step}: newest row first");
			continue;
		}
		let order = table(db, &format!("from t::r filter {{ p == '{p}' }}"), &["id", "v"]);
		let want: Vec<Vec<String>> =
			ring.iter().rev().map(|(id, v)| vec![id.to_string(), v.to_string()]).collect();
		assert_eq!(order, want, "{step}: partition {p}, newest row first");
	}
}

fn run_ring_model(partitioned: bool, capacity: usize, seed: u64) {
	temp_dir(|dir| {
		let path = dir.join(format!("ring_model_{partitioned}_{capacity}_{seed}.reifydb"));
		let mut db = open(&path);
		db.admin("create namespace t");
		db.admin(&match partitioned {
			true => format!(
				"create ringbuffer t::r {{ id: uint64, p: utf8, v: int64 }} with {{ capacity: {capacity}, partition: {{ by: {{ p }} }} }}"
			),
			false => format!("create ringbuffer t::r {{ id: uint64, p: utf8, v: int64 }} with {{ capacity: {capacity} }}"),
		});
		let names: &[&'static str] = match partitioned {
			true => &PARTITIONS,
			false => &["a"],
		};
		let mut model: RingModel = names.iter().map(|p| (*p, VecDeque::new())).collect();
		let mut rng = Lcg(seed);
		let mut next_id = 0;
		for step in 0..70 {
			let what = match rng.next(10) {
				0..=5 => {
					let count = 1 + rng.next(capacity as u64 + 3);
					let mut batch = Vec::new();
					for _ in 0..count {
						next_id += 1;
						let slot = rng.next(names.len() as u64) as usize;
						let v = rng.next(1000) as i64;
						batch.push(format!("{{ id: {next_id}, p: '{}', v: {v} }}", names[slot]));
						model[slot].1.push_back((next_id, v));
						if model[slot].1.len() > capacity {
							model[slot].1.pop_front();
						}
					}
					db.command(&format!("insert t::r [{}]", batch.join(", ")));
					format!("insert of {count}")
				}
				6..=7 => {
					let odd = rng.next(2);
					db.command(&format!("update t::r {{ v: v + 1000 }} filter {{ id % 2 == {odd} }}"));
					for (_, ring) in model.iter_mut() {
						ring.iter_mut().filter(|(id, _)| id % 2 == odd).for_each(|(_, v)| *v += 1000);
					}
					format!("update of ids with remainder {odd}")
				}
				_ => {
					let third = rng.next(3);
					db.command(&format!("delete t::r filter {{ id % 3 == {third} }}"));
					for (_, ring) in model.iter_mut() {
						ring.retain(|(id, _)| id % 3 != third);
					}
					format!("delete of ids with remainder {third}")
				}
			};
			let step_name = format!("capacity {capacity} seed {seed} step {step} ({what})");
			assert_ring_equals_model(&db, &model, partitioned, &step_name);
			if step % 4 == 3 {
				db.stop();
				drop(db);
				db = open(&path);
				assert_ring_equals_model(&db, &model, partitioned, &format!("{step_name} after restart"));
			}
		}
		db.stop();
		Ok(())
	})
	.unwrap();
}

#[test]
fn a_ring_buffer_equals_a_bounded_queue_model_at_every_step_and_after_a_restart_at_every_head() {
	// Without a head that survives delete, wrap and restart, the ring evicts a live row or returns an evicted one.
	for (capacity, seed) in [(1, 11), (2, 12), (5, 13)] {
		run_ring_model(false, capacity, seed);
	}
}

#[test]
fn a_partitioned_ring_buffer_keeps_its_capacity_per_partition_under_random_writes_and_restarts() {
	// With one shared head, a busy partition would evict the rows of a quiet one.
	for (capacity, seed) in [(1, 21), (3, 22), (4, 23)] {
		run_ring_model(true, capacity, seed);
	}
}

#[test]
fn concurrent_writers_leave_a_ring_buffer_with_exactly_its_capacity_of_the_newest_rows() {
	// Two writers that read the same head would both place a row in one slot, or leave more rows than the capacity.
	let db = TestDb::builder().running_clock().memory();
	db.admin("create namespace t");
	db.admin("create ringbuffer t::r { id: uint64, w: uint64 } with { capacity: 16 }");
	let engine = db.engine().clone();
	let written: Vec<Vec<u64>> = thread::scope(|scope| {
		let handles: Vec<_> = (0..4u64)
			.map(|writer| {
				let engine = engine.clone();
				scope.spawn(move || {
					let mut done = Vec::new();
					for n in 0..60u64 {
						let id = writer * 1000 + n;
						let rql = format!("insert t::r [{{ id: {id}, w: {writer} }}]");
						let mut attempts = 0;
						loop {
							let mut command = engine
								.begin_command(IdentityId::system())
								.expect("begin command");
							let result = command.rql(&rql, Params::None);
							if result.error.is_none() && command.commit().is_ok() {
								done.push(id);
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
		handles.into_iter().map(|handle| handle.join().expect("writer")).collect()
	});
	assert!(written.iter().all(|ids| ids.len() == 60));

	let found: Vec<u64> = table(&db, "from t::r", &["id"]).concat().iter().map(|id| id.parse().unwrap()).collect();
	assert_eq!(found.len(), 16, "the ring holds {found:?}");
	let mut distinct = found.clone();
	distinct.sort_unstable();
	distinct.dedup();
	assert_eq!(distinct.len(), 16, "the ring holds a row twice: {found:?}");
	for writer in 0..4u64 {
		let own: Vec<u64> = found.iter().copied().filter(|id| id / 1000 == writer).collect();
		assert!(
			own.windows(2).all(|pair| pair[0] > pair[1]),
			"writer {writer} rows are out of order: {found:?}"
		);
		if let Some(oldest) = own.last() {
			let want: Vec<u64> = (*oldest..writer * 1000 + 60).rev().collect();
			assert_eq!(own, want, "writer {writer} lost a row newer than one the ring still holds");
		}
	}
}
