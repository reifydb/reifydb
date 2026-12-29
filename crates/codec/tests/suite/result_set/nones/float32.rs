// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::f32::consts::PI;

use reifydb_value::value::{Value, value_type::ValueType};

use crate::result_set::common::{ColumnData, data};

fn make(v: Vec<f32>) -> ColumnData {
	data(ValueType::Float32, v.into_iter().map(Value::float32))
}

crate::nones_tests! {
	values: vec![0.0f32, 1.5, -PI, 1e10, f32::MAX],
	inner_type: ValueType::Float32,
}
