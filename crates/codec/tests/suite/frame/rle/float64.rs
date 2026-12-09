// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::iter::repeat_n;

use arrow_array::Float64Array;
use reifydb_value::value::value_type::ValueType;

use crate::frame::common::{ColumnData, data};

fn make(v: Vec<f64>) -> ColumnData {
	data(ValueType::Float64, Float64Array::from(v))
}

crate::rle_tests! {
	repeated: {
		let mut v = Vec::new();
		for val in [1.0f64, 2.0, 3.0, 4.0, 5.0] {
			v.extend(repeat_n(val, 100));
		}
		v
	},
	unique: (0..100).map(|i| i as f64 * 0.7 + 0.13).collect::<Vec<_>>(),
}
