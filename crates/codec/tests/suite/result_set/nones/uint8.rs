// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{Value, value_type::ValueType};

use crate::result_set::common::{ColumnData, data};

fn make(v: Vec<u8>) -> ColumnData {
	data(ValueType::Uint8, v.into_iter().map(Value::Uint8))
}

crate::nones_tests! {
	values: vec![0u8, 1, 42, 200, u8::MAX],
	inner_type: ValueType::Uint8,
}
