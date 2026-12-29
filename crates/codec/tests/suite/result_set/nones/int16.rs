// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{Value, value_type::ValueType};

use crate::result_set::common::{ColumnData, data};

fn make(v: Vec<i16>) -> ColumnData {
	data(ValueType::Int16, v.into_iter().map(Value::Int16))
}

crate::nones_tests! {
	values: vec![-1000i16, 0, 42, 12345, i16::MAX],
	inner_type: ValueType::Int16,
}
