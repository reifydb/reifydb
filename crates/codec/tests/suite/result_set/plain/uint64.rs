// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{Value, value_type::ValueType};

use crate::result_set::common::{ColumnData, data};

fn make(v: Vec<u64>) -> ColumnData {
	data(ValueType::Uint64, v.into_iter().map(Value::Uint64))
}

crate::plain_tests! {
	typical: vec![0u64, 1, 1_000_000_000, u64::MAX - 1],
	boundary: vec![u64::MIN, 1, u64::MAX],
	single: 0u64,
}
