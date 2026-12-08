// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::RecordBatch;
use reifydb_core::{
	common::TimeSource,
	interface::catalog::{
		column::{Column, ColumnIndex},
		id::{buffer::SeriesId, column::ColumnId, object::NamespaceId},
		series::{Series, SeriesKey},
	},
	value::{batch::batch, column::builder::ColumnBuilder},
};
use reifydb_routine_abi::value_call::split_batch;
use reifydb_value::{
	error::ValueError,
	value::{Value, constraint::TypeConstraint, value_type::ValueType},
};

use super::series_delete_keys;

fn series() -> Series {
	let column = |index: u8, name: &str| Column {
		id: ColumnId(index as u64 + 1),
		name: name.to_string(),
		constraint: TypeConstraint::unconstrained(ValueType::Int32),
		properties: vec![],
		index: ColumnIndex(index),
		auto_increment: false,
		dictionary_id: None,
	};
	Series {
		id: SeriesId(1),
		namespace: NamespaceId(1),
		name: "s".to_string(),
		columns: vec![column(0, "k"), column(1, "v")],
		tag: None,
		key: SeriesKey::Integer {
			column: "k".to_string(),
		},
		primary_key: None,
		partition_by: vec![],
		time: TimeSource::None,
		encoding: None,
	}
}

fn input(name: &str, ty: ValueType, values: Vec<Value>) -> RecordBatch {
	let mut builder = ColumnBuilder::with_capacity(ty, values.len());
	for value in values {
		builder.push_value(value);
	}
	batch(vec![builder.finish(name)]).unwrap()
}

fn delete_keys(series: &Series, columns: &RecordBatch) -> Result<Vec<u64>, ValueError> {
	// Keys must be read from rows split off the batch, as the delete input hands them over, or the row path goes
	// untested.
	let (layout, rows) = split_batch(columns)?;
	series_delete_keys(series, &layout, &rows)
}

#[test]
fn a_delete_key_that_does_not_convert_is_an_error() {
	let series = series();
	let optional = ValueType::Option(Box::new(ValueType::Int32));

	let converted = delete_keys(&series, &input("k", ValueType::Int32, vec![Value::Int32(1), Value::Int32(7)]));

	assert_eq!(converted.unwrap(), vec![1, 7]);
	for (label, columns) in [
		("a missing key column", input("v", ValueType::Int32, vec![Value::Int32(1)])),
		("a none key", input("k", optional, vec![Value::Int32(1), Value::none_of(ValueType::Int32)])),
		("a negative key", input("k", ValueType::Int32, vec![Value::Int32(-5)])),
	] {
		let error = delete_keys(&series, &columns).expect_err(label);
		assert_eq!(error.0.code, "INTERNAL_ERROR", "{label}");
	}
}
