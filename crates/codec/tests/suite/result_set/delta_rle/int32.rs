// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{Value, value_type::ValueType};

use crate::result_set::common::{ColumnData, data};

fn make(v: Vec<i32>) -> ColumnData {
	data(ValueType::Int32, v.into_iter().map(Value::Int32))
}

crate::delta_rle_tests! {
	constant_stride: (1..=500i32).collect::<Vec<_>>(),
	descending_stride: (1..=500i32).rev().collect::<Vec<_>>(),
}
