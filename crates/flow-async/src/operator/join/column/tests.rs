// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_testing::flow::rows::{layout_of, rows_of};
use reifydb_value::value::value_type::{ValueType, type_spec::TypeSpec};

use super::*;

fn side(times: &[Option<i64>]) -> SideRows {
	let layout = layout_of(&[
		("k", TypeSpec::bare(ValueType::Int32)),
		(SystemColumn::RowNumbers.name(), TypeSpec::bare(ValueType::Uint64)),
		(SystemColumn::Time.name(), TypeSpec::optional(ValueType::DateTime)),
	]);
	let rows = times
		.iter()
		.enumerate()
		.map(|(at, time)| {
			let time = match time {
				Some(nanos) => Value::DateTime(DateTime::from_nanos(*nanos)),
				None => Value::none_of(ValueType::DateTime),
			};
			vec![
				("k", Value::Int32(at as i32)),
				(SystemColumn::RowNumbers.name(), Value::Uint64(at as u64 + 1)),
				(SystemColumn::Time.name(), time),
			]
		})
		.collect();
	SideRows::new(&layout, rows_of(&layout, rows).into()).unwrap()
}

fn builder(left: &SideRows, right: &SideRows) -> Arc<JoinedRowsBuilder> {
	let output = || {
		joined_layout(
			left.layout(),
			right.layout(),
			&None,
			false,
			JoinType::Left,
			[SystemColumn::RowNumbers, SystemColumn::Time],
		)
	};
	JoinedRowsCache::new(None, false, JoinTime::Right).builder(output, left.layout(), Some(right.layout())).unwrap()
}

fn times(builder: &JoinedRowsBuilder, rows: Vec<Row>) -> Vec<Option<i64>> {
	let slot = system_slot(&builder.output, SystemColumn::Time).unwrap();
	rows.iter()
		.map(|row| match row.value(slot) {
			Value::DateTime(at) => Some(at.to_nanos()),
			_ => None,
		})
		.collect()
}

fn numbers(count: u64) -> Vec<RowNumber> {
	(1..=count).map(RowNumber).collect()
}

#[test]
fn every_joined_row_carries_the_time_of_its_own_right_row() {
	// Each right row has its own time, otherwise reading a neighbour's time would go unseen.
	let left = side(&[Some(1), Some(2)]);
	let right = side(&[Some(100), None, Some(300), Some(400)]);
	let builder = builder(&left, &right);

	let one = builder.join_many_to_one(&numbers(2), &left, &right, 2).unwrap();
	assert_eq!(times(&builder, one), [Some(300), Some(300)]);

	let untimed = builder.join_many_to_one(&numbers(2), &left, &right, 1).unwrap();
	assert_eq!(times(&builder, untimed), [Some(1), Some(2)]);

	let crossed = builder.join_cartesian(&numbers(6), &left, &[1, 0], &right, &[3, 1, 0]).unwrap();
	assert_eq!(times(&builder, crossed), [Some(400), Some(2), Some(100), Some(400), Some(1), Some(100)]);

	let slots = builder.join_slots(&numbers(3), &left, &[0, 1, 1], &right, &[Some(3), None, Some(2)]).unwrap();
	assert_eq!(times(&builder, slots), [Some(400), Some(2), Some(300)]);
}
