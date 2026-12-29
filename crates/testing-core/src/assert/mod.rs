// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::result_set::ResultSet;
use reifydb_value::{
	error::{Diagnostic, ValueError},
	value::{Value, datetime::DateTime, system_columns::SystemColumn},
};

pub trait ResultAssert<T> {
	fn assert_error(self, code: &str) -> Diagnostic;
}

impl<T> ResultAssert<T> for Result<T, ValueError> {
	#[track_caller]
	fn assert_error(self, code: &str) -> Diagnostic {
		match self {
			Ok(_) => panic!("expected error '{code}', but the statement succeeded"),
			Err(error) => {
				let diagnostic = error.diagnostic();
				assert_eq!(
					diagnostic.code, code,
					"expected diagnostic '{code}', found '{}'",
					diagnostic.code
				);
				diagnostic
			}
		}
	}
}

pub trait ResultSetAssert {
	fn assert(&self) -> ResultSetAssertion<'_>;
}

impl ResultSetAssert for ResultSet {
	fn assert(&self) -> ResultSetAssertion<'_> {
		ResultSetAssertion {
			result_set: self,
		}
	}
}

impl ResultSetAssert for [ResultSet] {
	fn assert(&self) -> ResultSetAssertion<'_> {
		let result_set = self.first().unwrap_or_else(|| panic!("expected at least one result set, found none"));
		ResultSetAssertion {
			result_set,
		}
	}
}

pub struct ResultSetAssertion<'a> {
	result_set: &'a ResultSet,
}

impl<'a> ResultSetAssertion<'a> {
	pub fn row_count(&self, expected: usize) -> &Self {
		let actual = self.result_set.row_count();
		assert_eq!(actual, expected, "expected {expected} rows, found {actual}");
		self
	}

	pub fn is_empty(&self) -> &Self {
		self.row_count(0)
	}

	pub fn column_ascending(&self, name: &str) -> &Self {
		let values = column_values(self.result_set, name);
		for pair in values.windows(2) {
			assert!(
				pair[0] <= pair[1],
				"column '{name}' is not ascending: {:?} comes before {:?}",
				pair[0],
				pair[1]
			);
		}
		self
	}

	pub fn column_descending(&self, name: &str) -> &Self {
		let values = column_values(self.result_set, name);
		for pair in values.windows(2) {
			assert!(
				pair[0] >= pair[1],
				"column '{name}' is not descending: {:?} comes before {:?}",
				pair[0],
				pair[1]
			);
		}
		self
	}

	pub fn column(&self, name: &str, expected: &[Value]) -> &Self {
		let actual = column_values(self.result_set, name);
		assert_eq!(
			actual.as_slice(),
			expected,
			"column '{name}' mismatch: expected {expected:?}, found {actual:?}"
		);
		self
	}

	pub fn row(&self, index: usize) -> RowAssertion {
		let rows = rows_without_system_columns(self.result_set);
		assert!(index < rows.len(), "row index {index} out of range (total: {})", rows.len());
		RowAssertion {
			row: rows.into_iter().nth(index).unwrap(),
			index,
		}
	}
}

pub struct RowAssertion {
	row: Vec<(String, Value)>,
	index: usize,
}

impl RowAssertion {
	pub fn value(&self, column: &str, expected: Value) -> &Self {
		let actual =
			self.row.iter()
				.find(|(name, _)| name == column)
				.map(|(_, value)| value.clone())
				.unwrap_or_else(|| panic!("row {} has no column '{column}'", self.index));
		assert_eq!(
			actual, expected,
			"row {} column '{column}' mismatch: expected {expected:?}, found {actual:?}",
			self.index
		);
		self
	}
}

fn rows_without_system_columns(result_set: &ResultSet) -> Vec<Vec<(String, Value)>> {
	result_set
		.to_rows()
		.into_iter()
		.map(|row| row.into_iter().filter(|(name, _)| SystemColumn::from_name(name).is_none()).collect())
		.collect()
}

pub fn column_values(result_set: &ResultSet, name: &str) -> Vec<Value> {
	rows_without_system_columns(result_set)
		.into_iter()
		.map(|row| {
			row.into_iter()
				.find(|(column, _)| column == name)
				.map(|(_, value)| value)
				.unwrap_or_else(|| panic!("result set has no column '{name}'"))
		})
		.collect()
}

pub fn rows(result_sets: &[ResultSet]) -> Vec<Vec<(String, Value)>> {
	result_sets.iter().flat_map(rows_without_system_columns).collect()
}

pub fn assert_same_rows(actual: &[ResultSet], expected: &[ResultSet]) {
	let sort_key = |rows: Vec<Vec<(String, Value)>>| {
		let mut rows = rows;
		rows.sort_by_key(|row| format!("{row:?}"));
		rows
	};
	let actual_rows = sort_key(rows(actual));
	let expected_rows = sort_key(rows(expected));
	assert_eq!(
		actual_rows, expected_rows,
		"row sets differ:\n  actual:   {actual_rows:?}\n  expected: {expected_rows:?}"
	);
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TimedRow {
	pub columns: Vec<(String, Value)>,
	pub time: DateTime,
}

pub fn timed_rows(result_sets: &[ResultSet]) -> Vec<TimedRow> {
	result_sets
		.iter()
		.flat_map(|result_set| {
			let times: Vec<DateTime> = result_set.column("#time").map_or_else(Vec::new, |values| {
				values.map(|value| match value {
					Value::DateTime(time) => time,
					other => panic!("#time holds {other:?}, not a datetime"),
				})
				.collect()
			});
			rows_without_system_columns(result_set).into_iter().zip(times)
		})
		.map(|(columns, time)| TimedRow {
			columns,
			time,
		})
		.collect()
}

pub fn assert_same_timed_rows(actual: &[ResultSet], expected: &[ResultSet]) {
	let sort_key = |rows: Vec<TimedRow>| {
		let mut rows = rows;
		rows.sort_by_key(|row| format!("{row:?}"));
		rows
	};
	let actual_rows = sort_key(timed_rows(actual));
	let expected_rows = sort_key(timed_rows(expected));
	assert_eq!(
		actual_rows, expected_rows,
		"row sets differ once #time is included:\n  actual:   {actual_rows:?}\n  expected: {expected_rows:?}"
	);
}

pub fn assert_result_sets_eq(actual: &[ResultSet], expected: &[ResultSet]) {
	assert_eq!(
		actual.len(),
		expected.len(),
		"result set count mismatch: expected {}, found {}",
		expected.len(),
		actual.len()
	);
	for (index, (a, e)) in actual.iter().zip(expected.iter()).enumerate() {
		let (actual_rows, expected_rows) = (rows_without_system_columns(a), rows_without_system_columns(e));
		assert_eq!(
			actual_rows, expected_rows,
			"result set {index} mismatch: expected {expected_rows:?}, found {actual_rows:?}"
		);
	}
}
