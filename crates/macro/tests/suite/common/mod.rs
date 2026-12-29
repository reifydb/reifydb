// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::{
	result_set::{ResultSet, rows::Rows},
	row::{layout::RowLayout, view::Row},
};
use reifydb_value::value::{
	Value,
	date::Date,
	datetime::DateTime,
	time::Time,
	uuid::{Uuid4, Uuid7},
	value_type::{ValueType, field::FieldType},
};

type TestColumn = (String, FieldType, Vec<Value>);

fn column(name: &str, ty: ValueType, values: Vec<Value>) -> TestColumn {
	declared_column(name, ty, false, values)
}

fn optional_column(name: &str, ty: ValueType, values: Vec<Value>) -> TestColumn {
	declared_column(name, ty, true, values)
}

fn declared_column(name: &str, value_type: ValueType, optional: bool, values: Vec<Value>) -> TestColumn {
	let field_type = FieldType {
		value_type,
		optional,
		bytes_max: None,
		dictionary_id: None,
		sumtype: None,
		none_only: false,
	};
	(name.to_string(), field_type, values)
}

fn optional<T>(values: Vec<Option<T>>, value: impl Fn(T) -> Value) -> Vec<Value> {
	values.into_iter().map(|v| v.map(&value).unwrap_or_else(Value::none)).collect()
}

pub fn int64_column(name: &str, values: Vec<i64>) -> TestColumn {
	column(name, ValueType::Int64, values.into_iter().map(Value::Int64).collect())
}

pub fn int32_column(name: &str, values: Vec<i32>) -> TestColumn {
	column(name, ValueType::Int32, values.into_iter().map(Value::Int32).collect())
}

pub fn int16_column(name: &str, values: Vec<i16>) -> TestColumn {
	column(name, ValueType::Int16, values.into_iter().map(Value::Int16).collect())
}

pub fn int8_column(name: &str, values: Vec<i8>) -> TestColumn {
	column(name, ValueType::Int8, values.into_iter().map(Value::Int8).collect())
}

pub fn int128_column(name: &str, values: Vec<i128>) -> TestColumn {
	column(name, ValueType::Int128, values.into_iter().map(Value::Int128).collect())
}

pub fn uint64_column(name: &str, values: Vec<u64>) -> TestColumn {
	column(name, ValueType::Uint64, values.into_iter().map(Value::Uint64).collect())
}

pub fn uint32_column(name: &str, values: Vec<u32>) -> TestColumn {
	column(name, ValueType::Uint32, values.into_iter().map(Value::Uint32).collect())
}

pub fn uint16_column(name: &str, values: Vec<u16>) -> TestColumn {
	column(name, ValueType::Uint16, values.into_iter().map(Value::Uint16).collect())
}

pub fn uint8_column(name: &str, values: Vec<u8>) -> TestColumn {
	column(name, ValueType::Uint8, values.into_iter().map(Value::Uint8).collect())
}

pub fn uint128_column(name: &str, values: Vec<u128>) -> TestColumn {
	column(name, ValueType::Uint128, values.into_iter().map(Value::Uint128).collect())
}

pub fn float64_column(name: &str, values: Vec<f64>) -> TestColumn {
	column(name, ValueType::Float64, values.into_iter().map(Value::float64).collect())
}

pub fn float32_column(name: &str, values: Vec<f32>) -> TestColumn {
	column(name, ValueType::Float32, values.into_iter().map(Value::float32).collect())
}

pub fn bool_column(name: &str, values: Vec<bool>) -> TestColumn {
	column(name, ValueType::Bool, values.into_iter().map(Value::Bool).collect())
}

pub fn utf8_column(name: &str, values: Vec<&str>) -> TestColumn {
	column(name, ValueType::Utf8, values.into_iter().map(|s: &str| Value::Utf8(s.to_string())).collect())
}

pub fn utf8_column_owned(name: &str, values: Vec<String>) -> TestColumn {
	column(name, ValueType::Utf8, values.into_iter().map(Value::Utf8).collect())
}

pub fn date_column(name: &str, values: Vec<Date>) -> TestColumn {
	column(name, ValueType::Date, values.into_iter().map(Value::Date).collect())
}

pub fn datetime_column(name: &str, values: Vec<DateTime>) -> TestColumn {
	column(name, ValueType::DateTime, values.into_iter().map(Value::DateTime).collect())
}

pub fn time_column(name: &str, values: Vec<Time>) -> TestColumn {
	column(name, ValueType::Time, values.into_iter().map(Value::Time).collect())
}

pub fn uuid4_column(name: &str, values: Vec<Uuid4>) -> TestColumn {
	column(name, ValueType::Uuid4, values.into_iter().map(Value::Uuid4).collect())
}

pub fn uuid7_column(name: &str, values: Vec<Uuid7>) -> TestColumn {
	column(name, ValueType::Uuid7, values.into_iter().map(Value::Uuid7).collect())
}

pub fn optional_int64_column(name: &str, values: Vec<Option<i64>>) -> TestColumn {
	optional_column(name, ValueType::Int64, optional(values, Value::Int64))
}

pub fn optional_utf8_column(name: &str, values: Vec<Option<&str>>) -> TestColumn {
	optional_column(name, ValueType::Utf8, optional(values, |s| Value::Utf8(s.to_string())))
}

pub fn result_set(columns: Vec<TestColumn>) -> ResultSet {
	let layout = RowLayout::overlay(columns.iter().map(|(name, field_type, _)| (name.clone(), field_type.clone())))
		.expect("the test columns form a layout");
	let row_count = columns.first().map_or(0, |(_, _, values)| values.len());
	assert!(
		columns.iter().all(|(_, _, values)| values.len() == row_count),
		"the test columns must have one length"
	);
	let rows = (0..row_count)
		.map(|index| {
			let values: Vec<Value> = columns.iter().map(|(_, _, values)| values[index].clone()).collect();
			Row::new(Default::default(), values.into())
		})
		.collect();
	ResultSet {
		layout: Arc::new(layout),
		rows: Rows::new(rows),
		op: None,
	}
}
