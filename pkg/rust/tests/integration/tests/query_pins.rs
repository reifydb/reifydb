// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb::{ConfigKey, Value};
use reifydb_testing::{assert::column_values, db::TestDb, prelude::*};

fn texts(db: &TestDb, rql: &str, column: &str) -> Vec<String> {
	// Values are compared as text, so a test never depends on the integer width a query picks.
	column_values(&db.query(rql)[0], column).iter().map(|value| value.to_string()).collect()
}

fn batched_db(batch: u16) -> TestDb {
	// The batch size must be explicit, otherwise a boundary test silently runs inside one batch.
	TestDb::builder().running_clock().with_config(ConfigKey::QueryRowBatchSize, Value::Uint16(batch)).memory()
}

fn optional_db(batch: u16) -> TestDb {
	// Thirteen rows over four groups, so every batch size under test splits a group across batches.
	let db = batched_db(batch);
	db.admin("create namespace t");
	db.admin("create table t::b { id: int32, g: int32, v: Option(int32) }");
	db.command(
		"insert t::b [{ id: 1, g: 1, v: 1 }, { id: 2, g: 2, v: 2 }, { id: 3, g: 1, v: 3 }, { id: 4, g: 2, v: none }, { id: 5, g: 1, v: 5 }, { id: 6, g: 3, v: 6 }, { id: 7, g: 1, v: 7 }, { id: 8, g: 2, v: 8 }, { id: 9, g: 3, v: 9 }, { id: 10, g: 1, v: none }, { id: 11, g: 4, v: none }, { id: 12, g: 1, v: 12 }, { id: 13, g: 2, v: 13 }]",
	);
	db
}

#[test]
fn a_comparison_with_none_is_none_under_every_operator_and_never_keeps_the_row() {
	// Without three valued logic, `v != 1` or `not (v < 3)` would return the rows whose v is none.
	let db = optional_db(4);

	assert!(texts(&db, "from t::b filter { v == none }", "id").is_empty());
	assert!(texts(&db, "from t::b filter { v != none }", "id").is_empty());
	assert_eq!(texts(&db, "from t::b filter { v != 1 } aggregate { c: math::count(id) }", "c"), ["9"]);
	assert_eq!(texts(&db, "from t::b filter { not (v < 3) } aggregate { c: math::count(id) }", "c"), ["8"]);
	assert_eq!(texts(&db, "from t::b filter { v not in [1, 3] } aggregate { c: math::count(id) }", "c"), ["8"]);
	assert_eq!(texts(&db, "from t::b filter { v > 0 or id > 0 } aggregate { c: math::count(id) }", "c"), ["13"]);
	assert_eq!(texts(&db, "from t::b filter { is::none(v) } sort { id: asc } map { id }", "id"), ["4", "10", "11"]);
}

#[test]
fn none_sorts_after_every_value_ascending_and_before_every_value_descending() {
	// Without one fixed place for none, a sort with take could return different rows per direction.
	let db = optional_db(4);

	assert_eq!(texts(&db, "from t::b sort { v: asc, id: asc } take 2 map { id }", "id"), ["1", "2"]);
	assert_eq!(texts(&db, "from t::b sort { v: desc, id: asc } take 4 map { id }", "id"), ["4", "10", "11", "13"]);
}

#[test]
fn an_aggregate_skips_none_and_returns_none_for_a_group_that_holds_only_none() {
	// Without skipping none, a single none would turn the sum, min and max of its group into none.
	let db = optional_db(4);

	let rql = "from t::b aggregate { c: math::count(id), cv: math::count(v), s: math::sum(v), mn: math::min(v), mx: math::max(v) } by { g } sort { g: asc }";
	assert_eq!(texts(&db, rql, "c"), ["6", "4", "2", "1"]);
	assert_eq!(texts(&db, rql, "cv"), ["5", "3", "2", "0"]);
	assert_eq!(texts(&db, rql, "s"), ["28", "23", "15", "none"]);
	assert_eq!(texts(&db, rql, "mn"), ["1", "2", "6", "none"]);
	assert_eq!(texts(&db, rql, "mx"), ["12", "13", "9", "none"]);
}

#[test]
fn sort_take_distinct_and_aggregate_return_the_same_rows_at_every_batch_size() {
	// Without batch independent operators, a group or a sort run that spans a batch boundary loses or repeats rows.
	let queries = [
		("from t::b sort { g: asc, id: desc } take 5 map { id }", "id"),
		("from t::b sort { v: desc, id: asc } take 6 map { id }", "id"),
		("from t::b filter { g == 1 } sort { id: asc } take 5 map { id }", "id"),
		("from t::b distinct { g } sort { g: asc } map { g }", "g"),
		("from t::b aggregate { s: math::sum(v) } by { g } sort { g: asc }", "s"),
		("from t::b aggregate { c: math::count(id) } by { g } sort { c: desc, g: asc } take 2", "c"),
		("from t::b take 5 map { id }", "id"),
	];
	let expected: Vec<Vec<String>> = {
		let db = optional_db(128);
		queries.iter().map(|(rql, column)| texts(&db, rql, column)).collect()
	};
	assert_eq!(expected[0], ["12", "10", "7", "5", "3"]);
	assert_eq!(expected[4], ["28", "23", "15", "none"]);

	for batch in [1, 2, 3, 4, 5, 12, 13, 14] {
		let db = optional_db(batch);
		for ((rql, column), want) in queries.iter().zip(&expected) {
			assert_eq!(&texts(&db, rql, column), want, "batch size {batch}: `{rql}`");
		}
	}
}

#[test]
fn a_primary_key_filter_with_a_constant_outside_the_key_type_compares_by_value() {
	// Without a value comparison, 256 or -1 against a uint8 key would wrap and match a stored key.
	let db = batched_db(4);
	db.admin("create namespace t");
	db.admin("create table t::p { id: uint8, v: int32 }");
	db.admin("create primary key on t::p { id }");
	db.command(
		"insert t::p [{ id: 0, v: 0 }, { id: 1, v: 10 }, { id: 127, v: 30 }, { id: 128, v: 40 }, { id: 255, v: 50 }]",
	);

	assert!(texts(&db, "from t::p filter { id == 256 }", "id").is_empty());
	assert!(texts(&db, "from t::p filter { id == -1 }", "id").is_empty());
	assert!(texts(&db, "from t::p filter { id == 1.5 }", "id").is_empty());
	assert_eq!(texts(&db, "from t::p filter { id < 256 } aggregate { c: math::count(id) }", "c"), ["5"]);
	assert_eq!(texts(&db, "from t::p filter { id > -1 } aggregate { c: math::count(id) }", "c"), ["5"]);
	assert_eq!(texts(&db, "from t::p filter { id < 1.5 } sort { id: asc } map { id }", "id"), ["0", "1"]);
	assert_eq!(
		texts(&db, "from t::p filter { id in [1, 256, -1, 255] } sort { id: asc } map { id }", "id"),
		["1", "255"]
	);
}

#[test]
fn an_update_whose_filter_reads_the_column_it_writes_changes_each_row_once() {
	// Without a snapshot of the matching rows, a row moved past the filter bound would be updated again or skipped.
	let db = batched_db(2);
	db.admin("create namespace t");
	db.admin("create table t::u { id: int32, v: int32 }");
	db.command(
		"insert t::u [{ id: 1, v: 1 }, { id: 2, v: 2 }, { id: 3, v: 3 }, { id: 4, v: 14 }, { id: 5, v: 4 }]",
	);

	db.command("update t::u { v: v + 10 } filter { v < 5 }");

	assert_eq!(texts(&db, "from t::u sort { id: asc } map { v }", "v"), ["11", "12", "13", "14", "14"]);
}

#[test]
fn a_join_never_matches_none_keys_and_treats_negative_zero_as_zero() {
	// Without key equality rules, none would join none and -0.0 would miss 0.0.
	let db = batched_db(2);
	db.admin("create namespace t");
	db.admin("create table t::l { id: int32, k: Option(int32), f: Option(float64) }");
	db.admin("create table t::r { id: int32, k: Option(int32), f: Option(float64) }");
	db.command("insert t::l [{ id: 1, k: 1, f: 0.0 }, { id: 2, k: none, f: none }, { id: 3, k: 3, f: 1.5 }]");
	db.command("insert t::r [{ id: 10, k: 1, f: -0.0 }, { id: 20, k: none, f: none }, { id: 30, k: 1, f: 1.5 }]");

	assert_eq!(
		texts(&db, "from t::l inner join { from t::r } as r using (k, r.k) sort { r_id: asc }", "r_id"),
		["10", "30"]
	);
	assert_eq!(
		texts(
			&db,
			"from t::l left join { from t::r } as r using (k, r.k) filter { is::none(r_id) } sort { id: asc }",
			"id"
		),
		["2", "3"]
	);
	assert_eq!(
		texts(&db, "from t::l inner join { from t::r } as r using (f, r.f) sort { id: asc }", "r_id"),
		["10", "30"]
	);
}

#[test]
fn a_dictionary_column_sorts_and_compares_by_its_text_not_by_its_dictionary_id() {
	// Without decoding, the order would follow insertion order of the dictionary entries.
	let db = batched_db(2);
	db.admin("create namespace t");
	db.admin("create dictionary t::d for utf8 as uint32");
	db.admin("create table t::x { id: int32, s: utf8 with { dictionary: t::d } }");
	db.command("insert t::x [{ id: 1, s: \"b\" }, { id: 2, s: \"a\" }, { id: 3, s: \"c\" }, { id: 4, s: \"a\" }]");

	assert_eq!(texts(&db, "from t::x sort { s: asc, id: asc } map { id }", "id"), ["2", "4", "1", "3"]);
	assert_eq!(texts(&db, "from t::x filter { s > \"a\" } sort { id: asc } map { id }", "id"), ["1", "3"]);
	assert_eq!(
		texts(&db, "from t::x aggregate { c: math::count(id) } by { s } sort { s: asc }", "c"),
		["2", "1", "1"]
	);
}
