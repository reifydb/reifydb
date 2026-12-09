// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::Int64Array;
use reifydb_value::value::value_type::ValueType;

use crate::frame::common::{ColumnData, data};

fn make(v: Vec<i64>) -> ColumnData {
	data(ValueType::Int64, Int64Array::from(v))
}

crate::delta_tests! {
	ascending: (0..500i64).collect::<Vec<_>>(),
	descending: (0..500i64).rev().collect::<Vec<_>>(),
	unsorted: (0..500).map(|i| ((i * 7 + 13) % 97) as i64).collect::<Vec<_>>(),
}
