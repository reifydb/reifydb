// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::Value;

use crate::scenario::dataset::{Dataset, RowCount, TableSeed};

fn seed(count: RowCount) -> TableSeed {
	TableSeed {
		table: "bench::t",
		columns: &["id", "peer"],
		count,
		row: |index, scale| vec![Value::Int64(index as i64), Value::Int64((index % scale.max(1)) as i64)],
	}
}

#[test]
fn scaled_row_count_follows_the_profile_scale() {
	assert_eq!(seed(RowCount::Scaled).row_count(10_000), 10_000);
	assert_eq!(seed(RowCount::Scaled).row_count(1_000_000), 1_000_000);
}

#[test]
fn scaled_times_multiplies_the_profile_scale() {
	assert_eq!(seed(RowCount::ScaledTimes(3)).row_count(10_000), 30_000);
}

#[test]
fn fixed_row_count_ignores_the_profile_scale() {
	assert_eq!(seed(RowCount::Fixed(7)).row_count(1_000_000), 7);
}

#[test]
fn scaled_times_saturates_rather_than_overflowing() {
	assert_eq!(seed(RowCount::ScaledTimes(4)).row_count(u64::MAX), u64::MAX);
}

#[test]
fn generated_rows_see_both_index_and_scale() {
	let seed = seed(RowCount::Fixed(3));
	let rows: Vec<Vec<Value>> = seed.rows(2).collect();

	assert_eq!(rows.len(), 3);
	assert_eq!(rows[2][0], Value::Int64(2));
	assert_eq!(rows[2][1], Value::Int64(0));
}

#[test]
fn manual_dataset_row_count_is_its_literal_statement_count() {
	let dataset = Dataset::manual(
		vec!["create table bench::t { id: int64 }".to_string()],
		vec!["INSERT bench::t [{ id: 1 }]".to_string()],
	);

	assert_eq!(dataset.row_count(1_000_000), 1);
	assert!(dataset.is_manual());
}
