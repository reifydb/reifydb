// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeMap;

use arrow_array::ArrayRef;
use arrow_schema::FieldRef;
use reifydb_core::value::column::{
	builder::ColumnBuilder,
	view::group_by::{GroupId, GroupRows},
};
use reifydb_routine_abi::{Accumulator, error::RoutineError};
use reifydb_value::value::{Value, column_view::ColumnView, value_type::ValueType};

#[derive(Default)]
struct Total {
	totals: BTreeMap<GroupId, Option<i64>>,
}

impl Accumulator for Total {
	fn update(&mut self, args: &[(FieldRef, ArrayRef)], groups: &GroupRows) -> Result<(), RoutineError> {
		let view = ColumnView::try_from(&args[0])?;
		for (group, rows) in groups {
			let total = self.totals.entry(*group).or_insert(None);
			for row in rows {
				if let Value::Int32(value) = view.get_value(*row) {
					*total = Some(total.unwrap_or(0) + i64::from(value));
				}
			}
		}
		Ok(())
	}

	fn finalize(&mut self) -> Result<(Vec<GroupId>, (FieldRef, ArrayRef)), RoutineError> {
		let mut builder =
			ColumnBuilder::with_capacity(ValueType::Option(Box::new(ValueType::Int64)), self.totals.len());
		let mut groups = Vec::with_capacity(self.totals.len());
		for (group, total) in &self.totals {
			groups.push(*group);
			builder.push_value(match total {
				Some(total) => Value::Int64(*total),
				None => Value::none_of(ValueType::Int64),
			});
		}
		Ok((groups, builder.finish("total")))
	}

	fn heap_size(&self) -> usize {
		0
	}
}

fn rows() -> Vec<(GroupId, Value)> {
	vec![
		(GroupId(0), Value::Int32(1)),
		(GroupId(1), Value::Int32(3)),
		(GroupId(0), Value::none_of(ValueType::Int32)),
		(GroupId(2), Value::none_of(ValueType::Int32)),
		(GroupId(1), Value::Int32(4)),
		(GroupId(0), Value::Int32(20)),
	]
}

fn batch_fed() -> Total {
	let rows = rows();
	let mut builder = ColumnBuilder::with_capacity(ValueType::Option(Box::new(ValueType::Int32)), rows.len());
	let mut groups: GroupRows = Vec::new();
	for (row, (group, value)) in rows.into_iter().enumerate() {
		builder.push_value(value);
		match groups.iter_mut().find(|(seen, _)| *seen == group) {
			Some((_, indices)) => indices.push(row),
			None => groups.push((group, vec![row])),
		}
	}
	let mut total = Total::default();
	total.update(&[builder.finish("arg")], &groups).expect("the batch update succeeds");
	total
}

fn row_fed() -> Total {
	let mut total = Total::default();
	for (group, value) in rows() {
		total.update_value(group, &[value]).expect("the row update succeeds");
	}
	total
}

#[test]
fn rows_fed_one_at_a_time_finalize_as_the_batch_does() {
	// Each row must land in its own group with its own value; a none row must still make its group.
	let (batch_groups, batch_column) = batch_fed().finalize().expect("finalize succeeds");
	let (row_groups, row_column) = row_fed().finalize().expect("finalize succeeds");
	assert_eq!(row_groups, batch_groups);
	assert_eq!(row_column.0, batch_column.0, "the result field must be the same");
	assert_eq!(row_column.1.to_data(), batch_column.1.to_data());
}

#[test]
fn finalize_on_values_pairs_each_group_with_its_value_and_names_the_type() {
	// The type must be the finalized column's type and every group must keep its own value, none included.
	let (value_type, values) = row_fed().finalize_value().expect("finalize succeeds");
	assert_eq!(value_type, ValueType::Option(Box::new(ValueType::Int64)));
	assert_eq!(
		values,
		vec![
			(GroupId(0), Value::Int64(21)),
			(GroupId(1), Value::Int64(7)),
			(GroupId(2), Value::none_of(ValueType::Int64)),
		]
	);
}
