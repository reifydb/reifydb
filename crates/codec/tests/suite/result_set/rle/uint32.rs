// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::iter::repeat_n;

use reifydb_value::value::{Value, value_type::ValueType};

use crate::result_set::common::{ColumnData, data};

fn make(v: Vec<u32>) -> ColumnData {
	data(ValueType::Uint32, v.into_iter().map(Value::Uint32))
}

crate::rle_tests! {
	repeated: {
		let mut v = Vec::new();
		for val in [1000u32, 2000, 3000, 4000, 5000] {
			v.extend(repeat_n(val, 100));
		}
		v
	},
	unique: (0..100).map(|i| i as u32 * 7 + 13).collect::<Vec<_>>(),
}
