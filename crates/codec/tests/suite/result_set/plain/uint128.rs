// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{Value, value_type::ValueType};

use crate::result_set::common::{ColumnData, data};

fn make(v: Vec<u128>) -> ColumnData {
	data(ValueType::Uint128, v.into_iter().map(Value::Uint128))
}

crate::plain_tests! {
	typical: vec![0u128, 1, 1_000_000_000_000, u128::MAX - 1],
	boundary: vec![u128::MIN, 1, u128::MAX],
	single: 0u128,
}
