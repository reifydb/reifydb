// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::result_set::ResultSet;
use reifydb_testing::{
	engine::TestEngine,
	flow::rows::{normalized_columns, row_values},
};
use reifydb_value::value::{Value, system_columns::SystemColumn};

fn engine() -> TestEngine {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE QUEUE test::jobs { id: int32 } WITH { fifo: {} }");
	t
}

fn claim(t: &TestEngine, count_max: usize) -> ResultSet {
	let result_sets =
		t.command(&format!(r#"CALL queue::claim("w1", "test::jobs", {count_max}, duration::seconds(60))"#));
	result_sets.into_iter().next().expect("claim must always return a result set")
}

fn items(result_set: &ResultSet) -> Vec<u64> {
	let column = result_set_column(&result_set, "item").expect("claim must return an item column");
	(0..result_set.row_count())
		.map(|i| match column[i].clone() {
			Value::Uint64(n) => n,
			other => panic!("item must be Uint64, got {other:?}"),
		})
		.collect()
}

#[test]
fn an_empty_claim_still_carries_the_row_number_column() {
	// Without the claim's own row-number column an empty claim would lose its schema slot and differ from a full
	// one.
	let t = engine();
	let result_set = claim(&t, 5);
	assert_eq!(result_set.row_count(), 0, "nothing is enqueued, so nothing is claimed");
	assert!(
		result_set.layout.position(SystemColumn::RowNumbers.name()).is_some(),
		"an empty claim must still carry the row-number system column"
	);
	assert!(row_numbers(&result_set).is_empty(), "an empty claim holds no row numbers");
}

#[test]
fn claimed_rows_are_numbered_by_their_item_ids_not_by_position() {
	// If the caller numbered the rows 1..n instead, a second claim would hand back row numbers that name other
	// items.
	let t = engine();
	for id in 1..=4 {
		t.command(&format!("INSERT test::jobs [{{ id: {id} }}]"));
	}
	let first = claim(&t, 2);
	assert_eq!(first.row_count(), 2, "the first claim takes the two oldest items");
	let second = claim(&t, 2);
	let claimed = items(&second);
	assert_eq!(claimed.len(), 2, "the second claim takes the next two items");
	assert!(
		claimed.iter().all(|item| *item > 2),
		"the second claim must take items past the first two: {claimed:?}"
	);
	let numbers: Vec<u64> = row_numbers(&second);
	assert_eq!(numbers, claimed, "the row numbers must be the claimed item ids");
	assert_ne!(numbers, vec![1, 2], "the row numbers must not be the positional fallback");
}

fn row_numbers(result_set: &ResultSet) -> Vec<u64> {
	row_values(&result_set.layout, &result_set.rows, SystemColumn::RowNumbers.name())
		.into_iter()
		.map(|value| match value {
			Value::Uint64(n) => n,
			other => panic!("row number must be Uint64, got {other:?}"),
		})
		.collect()
}

fn result_set_column(result_set: &ResultSet, name: &str) -> Option<Vec<Value>> {
	normalized_columns(&result_set.layout, &result_set.rows)
		.into_iter()
		.find(|(column, _)| column == name)
		.map(|(_, values)| values)
}
