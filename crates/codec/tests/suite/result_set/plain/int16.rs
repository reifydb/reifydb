// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{Value, value_type::ValueType};

use crate::result_set::common::{ColumnData, data};

fn make(v: Vec<i16>) -> ColumnData {
	data(ValueType::Int16, v.into_iter().map(Value::Int16))
}

crate::plain_tests! {
	typical: vec![-1000i16, 0, 1000, 32000],
	boundary: vec![i16::MIN, -1, 0, 1, i16::MAX],
	single: 0i16,
}
