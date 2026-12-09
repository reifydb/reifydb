// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::RecordBatch;
use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_routine_abi::value_call::{collect_batch, rows_layout, split_batch};
use reifydb_value::value::{
	Value,
	value_type::{ValueType, field::FieldType},
};
use smallvec::SmallVec;

pub fn layout_of(columns: &[(&str, ValueType)]) -> RowLayout {
	RowLayout::overlay(columns.iter().map(|(name, value_type)| {
		(
			name.to_string(),
			FieldType {
				value_type: Some(value_type.clone()),
				..FieldType::default()
			},
		)
	}))
	.unwrap()
}

pub fn rows_of(layout: &RowLayout, rows: Vec<Vec<(&str, Value)>>) -> Vec<Row> {
	rows.into_iter()
		.map(|named| {
			let mut values: Vec<Option<Value>> = vec![None; layout.columns().len()];
			for (name, value) in named {
				let index = layout
					.position(name)
					.unwrap_or_else(|| panic!("column {name} is not in the layout"));
				values[index] = Some(value);
			}
			let values = values
				.into_iter()
				.zip(layout.columns())
				.map(|(value, column)| {
					value.unwrap_or_else(|| panic!("row has no value for column {}", column.name))
				})
				.collect();
			Row::new(SmallVec::new(), values)
		})
		.collect()
}

pub fn sparse_rows_of(layout: &RowLayout, rows: Vec<Vec<(&str, Value)>>) -> Vec<Row> {
	rows.into_iter()
		.map(|named| {
			let mut values: Vec<Value> = vec![Value::none(); layout.columns().len()];
			for (name, value) in named {
				let index = layout
					.position(name)
					.unwrap_or_else(|| panic!("column {name} is not in the layout"));
				values[index] = value;
			}
			Row::new(SmallVec::new(), values.into())
		})
		.collect()
}

pub fn row_values(layout: &RowLayout, rows: &[Row], name: &str) -> Vec<Value> {
	let layout = rows_layout(layout, rows).unwrap();
	let column = layout
		.columns()
		.iter()
		.find(|column| column.name == name)
		.unwrap_or_else(|| panic!("column {name} is not in the layout"));
	rows.iter().map(|row| row.value(column.slot)).collect()
}

pub fn rows_batch(layout: &RowLayout, rows: &[Row]) -> RecordBatch {
	collect_batch(&rows_layout(layout, rows).unwrap(), rows).unwrap()
}

pub fn batch_of(layout: &RowLayout, rows: &[Row]) -> RecordBatch {
	collect_batch(layout, rows).unwrap()
}

pub fn read_rows(batch: &RecordBatch) -> (RowLayout, Vec<Row>) {
	split_batch(batch).unwrap()
}

pub fn column_values(batch: &RecordBatch, name: &str) -> Vec<Value> {
	let (layout, rows) = read_rows(batch);
	let column = layout
		.columns()
		.iter()
		.find(|column| column.name == name)
		.unwrap_or_else(|| panic!("column {name} is not in the batch"));
	rows.iter().map(|row| row.value(column.slot)).collect()
}
