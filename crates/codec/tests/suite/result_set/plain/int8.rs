// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{Value, value_type::ValueType};

use crate::result_set::common::{ColumnData, data};

fn make(v: Vec<i8>) -> ColumnData {
	data(ValueType::Int8, v.into_iter().map(Value::Int8))
}

crate::plain_tests! {
	typical: vec![-10i8, 0, 42, 100],
	boundary: vec![i8::MIN, -1, 0, 1, i8::MAX],
	single: 0i8,
}
