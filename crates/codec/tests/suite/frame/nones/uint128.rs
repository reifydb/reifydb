// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{container::wide_int_array::wide_array, value_type::ValueType};

use crate::frame::common::{ColumnData, data};

fn make(v: Vec<u128>) -> ColumnData {
	data(ValueType::Uint128, wide_array(v))
}

crate::nones_tests! {
	values: vec![0u128, 1, 1_000_000_000_000, u128::MAX - 1, u128::MAX],
	inner_type: ValueType::Uint128,
}
