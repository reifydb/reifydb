// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::iter::repeat_n;

use reifydb_value::value::{Value, value_type::ValueType};

use crate::result_set::common::{ColumnData, data};

fn make(v: Vec<f32>) -> ColumnData {
	data(ValueType::Float32, v.into_iter().map(Value::float32))
}

crate::rle_tests! {
	repeated: {
		let mut v = Vec::new();
		for val in [1.0f32, 2.0, 3.0, 4.0, 5.0] {
			v.extend(repeat_n(val, 100));
		}
		v
	},
	unique: (0..100).map(|i| i as f32 * 0.7 + 0.13).collect::<Vec<_>>(),
}
