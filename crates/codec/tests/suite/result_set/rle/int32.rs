// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::iter::repeat_n;

use reifydb_value::value::{Value, value_type::ValueType};

use crate::result_set::common::{ColumnData, data};

fn make(v: Vec<i32>) -> ColumnData {
	data(ValueType::Int32, v.into_iter().map(Value::Int32))
}

crate::rle_tests! {
	repeated: {
		let mut v = Vec::new();
		for val in [10i32, 20, 30, 40, 50] {
			v.extend(repeat_n(val, 100));
		}
		v
	},
	unique: (0..100).map(|i| (i * 7 + 13) % 97).collect::<Vec<_>>(),
}
