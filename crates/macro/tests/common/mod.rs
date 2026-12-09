// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_routine_abi::value_call::split_batch;
use std::sync::Arc;

use arrow_array::{
	ArrayRef, BooleanArray, Float32Array, Float64Array, Int8Array, Int16Array, Int32Array, Int64Array,
	LargeStringArray, RecordBatch, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
};
use arrow_schema::{FieldRef, Schema};
use reifydb_codec::frame::Frame;
use reifydb_value::value::{
	container::{
		temporal_array::{date_array, datetime_array, time_array},
		uuid_array::{uuid4_array, uuid7_array},
		wide_int_array::wide_array,
	},
	date::Date,
	datetime::DateTime,
	time::Time,
	uuid::{Uuid4, Uuid7},
	value_type::{
		ValueType,
		field::{FieldType, named},
	},
};

fn column(name: &str, ty: ValueType, array: ArrayRef) -> (FieldRef, ArrayRef) {
	named(name, FieldType::from(ty), array)
}

pub fn int64_column(name: &str, values: Vec<i64>) -> (FieldRef, ArrayRef) {
	column(name, ValueType::Int64, Arc::new(Int64Array::from(values)))
}

pub fn int32_column(name: &str, values: Vec<i32>) -> (FieldRef, ArrayRef) {
	column(name, ValueType::Int32, Arc::new(Int32Array::from(values)))
}

pub fn int16_column(name: &str, values: Vec<i16>) -> (FieldRef, ArrayRef) {
	column(name, ValueType::Int16, Arc::new(Int16Array::from(values)))
}

pub fn int8_column(name: &str, values: Vec<i8>) -> (FieldRef, ArrayRef) {
	column(name, ValueType::Int8, Arc::new(Int8Array::from(values)))
}

pub fn int128_column(name: &str, values: Vec<i128>) -> (FieldRef, ArrayRef) {
	column(name, ValueType::Int128, Arc::new(wide_array(values)))
}

pub fn uint64_column(name: &str, values: Vec<u64>) -> (FieldRef, ArrayRef) {
	column(name, ValueType::Uint64, Arc::new(UInt64Array::from(values)))
}

pub fn uint32_column(name: &str, values: Vec<u32>) -> (FieldRef, ArrayRef) {
	column(name, ValueType::Uint32, Arc::new(UInt32Array::from(values)))
}

pub fn uint16_column(name: &str, values: Vec<u16>) -> (FieldRef, ArrayRef) {
	column(name, ValueType::Uint16, Arc::new(UInt16Array::from(values)))
}

pub fn uint8_column(name: &str, values: Vec<u8>) -> (FieldRef, ArrayRef) {
	column(name, ValueType::Uint8, Arc::new(UInt8Array::from(values)))
}

pub fn uint128_column(name: &str, values: Vec<u128>) -> (FieldRef, ArrayRef) {
	column(name, ValueType::Uint128, Arc::new(wide_array(values)))
}

pub fn float64_column(name: &str, values: Vec<f64>) -> (FieldRef, ArrayRef) {
	column(name, ValueType::Float64, Arc::new(Float64Array::from(values)))
}

pub fn float32_column(name: &str, values: Vec<f32>) -> (FieldRef, ArrayRef) {
	column(name, ValueType::Float32, Arc::new(Float32Array::from(values)))
}

pub fn bool_column(name: &str, values: Vec<bool>) -> (FieldRef, ArrayRef) {
	column(name, ValueType::Bool, Arc::new(BooleanArray::from(values)))
}

pub fn utf8_column(name: &str, values: Vec<&str>) -> (FieldRef, ArrayRef) {
	column(
		name,
		ValueType::Utf8,
		Arc::new(LargeStringArray::from(values.into_iter().map(|s| s.to_string()).collect::<Vec<String>>())),
	)
}

pub fn utf8_column_owned(name: &str, values: Vec<String>) -> (FieldRef, ArrayRef) {
	column(name, ValueType::Utf8, Arc::new(LargeStringArray::from(values)))
}

pub fn date_column(name: &str, values: Vec<Date>) -> (FieldRef, ArrayRef) {
	column(name, ValueType::Date, Arc::new(date_array(values)))
}

pub fn datetime_column(name: &str, values: Vec<DateTime>) -> (FieldRef, ArrayRef) {
	column(name, ValueType::DateTime, Arc::new(datetime_array(values)))
}

pub fn time_column(name: &str, values: Vec<Time>) -> (FieldRef, ArrayRef) {
	column(name, ValueType::Time, Arc::new(time_array(values)))
}

pub fn uuid4_column(name: &str, values: Vec<Uuid4>) -> (FieldRef, ArrayRef) {
	column(name, ValueType::Uuid4, Arc::new(uuid4_array(values)))
}

pub fn uuid7_column(name: &str, values: Vec<Uuid7>) -> (FieldRef, ArrayRef) {
	column(name, ValueType::Uuid7, Arc::new(uuid7_array(values)))
}

pub fn optional_int64_column(name: &str, values: Vec<Option<i64>>) -> (FieldRef, ArrayRef) {
	column(name, ValueType::Option(Box::new(ValueType::Int64)), Arc::new(Int64Array::from(values)))
}

pub fn optional_utf8_column(name: &str, values: Vec<Option<&str>>) -> (FieldRef, ArrayRef) {
	column(name, ValueType::Option(Box::new(ValueType::Utf8)), Arc::new(LargeStringArray::from(values)))
}

pub fn frame(columns: Vec<(FieldRef, ArrayRef)>) -> Frame {
	let (fields, arrays): (Vec<FieldRef>, Vec<ArrayRef>) = columns.into_iter().unzip();
	frame_from_batch(RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).expect("the test columns form a batch"))
}

fn frame_from_batch(batch: RecordBatch) -> Frame {
	let (layout, rows) = split_batch(&batch).unwrap();
	Frame {
		layout: Arc::new(layout),
		rows,
		op: None,
	}
}
