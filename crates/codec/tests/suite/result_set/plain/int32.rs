// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{Value, value_type::ValueType};

use crate::result_set::common::{ColumnData, data};

fn make(v: Vec<i32>) -> ColumnData {
	data(ValueType::Int32, v.into_iter().map(Value::Int32))
}

crate::plain_tests! {
	typical: vec![-2_000_000i32, 0, 42, 2_000_000],
	boundary: vec![i32::MIN, -1, 0, 1, i32::MAX],
	single: 0i32,
}
