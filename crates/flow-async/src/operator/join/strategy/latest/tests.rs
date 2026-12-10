// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_testing_flow::rows::{layout_of, rows_of};
use reifydb_value::value::{
	Value,
	datetime::DateTime,
	value_type::{ValueType, type_spec::TypeSpec},
};

use super::*;

fn right_rows(row_numbers: [u64; 2], sequences: Option<[u64; 2]>) -> SideRows {
	let changed_at = DateTime::from_nanos(1_000);
	let mut columns = vec![
		("v", TypeSpec::bare(ValueType::Int64)),
		(SystemColumn::RowNumbers.name(), TypeSpec::bare(ValueType::Uint64)),
		(SystemColumn::CreatedAt.name(), TypeSpec::bare(ValueType::DateTime)),
		(SystemColumn::UpdatedAt.name(), TypeSpec::bare(ValueType::DateTime)),
		(SystemColumn::Time.name(), TypeSpec::bare(ValueType::DateTime)),
	];
	if sequences.is_some() {
		columns.push((SystemColumn::Sequence.name(), TypeSpec::bare(ValueType::Uint64)));
	}
	let layout = layout_of(&columns);
	let rows = [10, 20]
		.into_iter()
		.enumerate()
		.map(|(index, v)| {
			let mut row = vec![
				("v", Value::Int64(v)),
				(SystemColumn::RowNumbers.name(), Value::Uint64(row_numbers[index])),
				(SystemColumn::CreatedAt.name(), Value::DateTime(changed_at)),
				(SystemColumn::UpdatedAt.name(), Value::DateTime(changed_at)),
				(SystemColumn::Time.name(), Value::DateTime(changed_at)),
			];
			if let Some(sequences) = sequences {
				row.push((SystemColumn::Sequence.name(), Value::Uint64(sequences[index])));
			}
			row
		})
		.collect();
	SideRows::new(&layout, rows_of(&layout, rows).into()).unwrap()
}

#[test]
fn an_equal_time_tie_on_a_wrapped_ring_goes_to_the_higher_sequence_not_the_higher_row_number() {
	let columns = right_rows([1, 3], Some([3, 2]));
	assert_eq!(winner_index(&columns, &JoinPick::latest()).unwrap(), Some(0));
	assert_eq!(winner_index(&columns, &JoinPick::earliest()).unwrap(), Some(1));
}

#[test]
fn an_equal_time_tie_without_a_sequence_column_falls_back_to_the_row_number() {
	let columns = right_rows([1, 3], None);
	assert_eq!(winner_index(&columns, &JoinPick::latest()).unwrap(), Some(1));
	assert_eq!(winner_index(&columns, &JoinPick::earliest()).unwrap(), Some(0));
}
