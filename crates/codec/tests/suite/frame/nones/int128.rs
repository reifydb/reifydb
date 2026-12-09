// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{container::wide_int_array::wide_array, value_type::ValueType};

use crate::frame::common::{ColumnData, data};

fn make(v: Vec<i128>) -> ColumnData {
	data(ValueType::Int128, wide_array(v))
}

crate::nones_tests! {
	values: vec![-1_000_000_000_000i128, 0, 42, 1_000_000_000_000, i128::MAX],
	inner_type: ValueType::Int128,
}
