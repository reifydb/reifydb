// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{Value, value_type::ValueType};

use crate::result_set::common::{ColumnData, data};

fn make(v: Vec<u128>) -> ColumnData {
	data(ValueType::Uint128, v.into_iter().map(Value::Uint128))
}

crate::delta_rle_tests! {
	constant_stride: (1..=500u128).collect::<Vec<_>>(),
	descending_stride: (1..=500u128).rev().collect::<Vec<_>>(),
}
