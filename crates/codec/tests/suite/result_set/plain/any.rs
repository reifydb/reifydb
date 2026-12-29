// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::f64::consts::PI;

use reifydb_value::value::{Value, ordered_f64::OrderedF64, value_type::ValueType};

use crate::result_set::common::{ColumnData, data};

fn make(v: Vec<Value>) -> ColumnData {
	data(ValueType::Any, v.into_iter().map(|value| Value::Any(Box::new(value))))
}

crate::plain_tests! {
	typical: vec![
		Value::Int32(42),
		Value::Utf8("hello".to_string()),
		Value::Bool(true),
		Value::Float64(OrderedF64::try_from(PI).unwrap()),
	],
	boundary: vec![
		Value::Int64(i64::MAX),
		Value::Int64(i64::MIN),
		Value::Uint64(u64::MAX),
	],
	single: Value::Int32(1),
}
