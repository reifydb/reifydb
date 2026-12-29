// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{Value, value_type::ValueType};

use crate::result_set::common::{ColumnData, data};

fn make(v: Vec<u32>) -> ColumnData {
	data(ValueType::Uint32, v.into_iter().map(Value::Uint32))
}

crate::plain_tests! {
	typical: vec![0u32, 1, 1_000_000, u32::MAX - 1],
	boundary: vec![u32::MIN, 1, u32::MAX],
	single: 0u32,
}
