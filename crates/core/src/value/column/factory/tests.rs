// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::{Array, TimestampNanosecondArray};
use arrow_schema::{DataType, TimeUnit};
use reifydb_value::{
	util::kernel,
	value::{
		Value, column_view::ColumnView, container::temporal_array::DATETIME_TIMEZONE, datetime::DateTime,
		ordered_f32::OrderedF32, ordered_f64::OrderedF64, value_type::ValueType,
	},
};

use super::*;
use crate::value::column::builder::ColumnBuilder;

fn expected_datetime_type() -> DataType {
	DataType::Timestamp(TimeUnit::Nanosecond, Some(DATETIME_TIMEZONE.into()))
}

#[test]
fn every_datetime_construction_path_agrees_on_the_arrow_data_type() {
	let (_, via_data) = datetime("c", vec![DateTime::from_nanos(0)]);
	let (_, via_builder) = ColumnBuilder::with_capacity(ValueType::DateTime, 1).finish("c");

	assert_eq!(via_data.data_type(), &expected_datetime_type());
	assert_eq!(via_builder.data_type(), &expected_datetime_type());
}

#[test]
fn interleaving_datetime_buffers_from_different_construction_paths_does_not_panic() {
	let (_, source) = datetime("c", vec![DateTime::from_nanos(1), DateTime::from_nanos(2)]);
	let (_, filler) = datetime("c", vec![DateTime::from_nanos(0)]);

	let source_array = source.as_any().downcast_ref::<TimestampNanosecondArray>().unwrap();
	let interleaved = kernel::interleaved(source_array, filler.as_ref(), &[(0, 1), (1, 0)]);

	assert_eq!(interleaved.len(), 2);
}

#[test]
fn test_from_many_float32_repeats_for_every_row() {
	let col = from_many("c", Value::Float32(OrderedF32::try_from(1.5).unwrap()), 3);
	let col = ColumnView::try_from(&col).unwrap();
	assert_eq!(col.len(), 3);
	assert_eq!(col.get_value(2), Value::Float32(OrderedF32::try_from(1.5).unwrap()));
}

#[test]
fn test_from_many_float64_repeats_for_every_row() {
	let col = from_many("c", Value::Float64(OrderedF64::try_from(2.5).unwrap()), 3);
	let col = ColumnView::try_from(&col).unwrap();
	assert_eq!(col.len(), 3);
	assert_eq!(col.get_value(2), Value::Float64(OrderedF64::try_from(2.5).unwrap()));
}
