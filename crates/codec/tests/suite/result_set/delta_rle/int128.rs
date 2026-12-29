// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{Value, value_type::ValueType};

use crate::result_set::common::{ColumnData, data};

fn make(v: Vec<i128>) -> ColumnData {
	data(ValueType::Int128, v.into_iter().map(Value::Int128))
}

crate::delta_rle_tests! {
	constant_stride: (1..=500i128).collect::<Vec<_>>(),
	descending_stride: (1..=500i128).rev().collect::<Vec<_>>(),
}
