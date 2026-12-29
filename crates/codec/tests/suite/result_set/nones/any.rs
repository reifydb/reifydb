// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::f64::consts::PI;

use reifydb_value::value::{
	Value, blob::Blob, date::Date, ordered_f64::OrderedF64, uuid::Uuid4, value_type::ValueType,
};

use crate::result_set::common::{ColumnData, data, optional};

fn make(v: Vec<Value>) -> ColumnData {
	data(ValueType::Any, v.into_iter().map(|value| Value::Any(Box::new(value))))
}

crate::nones_tests! {
	values: vec![
		Value::Int32(42),
		Value::Utf8("hello".to_string()),
		Value::Bool(true),
		Value::Float64(OrderedF64::try_from(PI).unwrap()),
		Value::Int64(i64::MIN),
	],
	inner_type: ValueType::Any,
}

#[test]
fn any_cell_holding_none_of_duration_round_trips() {
	// A none row next to a value must come back as a null row, never as an encoded none cell.
	crate::result_set::common::round_trip_column(
		"c",
		optional(data(ValueType::Any, [Value::none(), Value::Any(Box::new(Value::Int32(5)))]), &[false, true]),
	);
}

#[test]
fn any_cell_mixed_concrete_and_none_of_different_types_round_trips() {
	crate::result_set::common::round_trip_column(
		"c",
		data(
			ValueType::Any,
			[
				Value::Int32(1),
				Value::list_literal(vec![Value::none_of(ValueType::Duration)]),
				Value::Utf8("hello".to_string()),
				Value::list_literal(vec![Value::none_of(ValueType::Bool)]),
				Value::Blob(Blob::new(vec![1, 2, 3])),
				Value::list_literal(vec![Value::none()]),
				Value::Date(Date::from_days_since_epoch(0).unwrap()),
				Value::Uuid4(Uuid4(uuid::Uuid::nil())),
			]
			.map(|value| Value::Any(Box::new(value))),
		),
	);
}
