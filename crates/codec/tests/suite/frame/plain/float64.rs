// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::f64::consts::E;

use arrow_array::Float64Array;
use reifydb_value::value::value_type::ValueType;

use crate::frame::common::{ColumnData, data};

fn make(v: Vec<f64>) -> ColumnData {
	data(ValueType::Float64, Float64Array::from(v))
}

crate::plain_tests! {
	typical: vec![0.0f64, 1.5e100, -E, 42.0],
	boundary: vec![f64::MIN, -0.0, 0.0, f64::EPSILON, f64::MAX],
	single: 0.0f64,
}
