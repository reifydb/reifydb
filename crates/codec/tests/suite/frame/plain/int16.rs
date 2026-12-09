// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::Int16Array;
use reifydb_value::value::value_type::ValueType;

use crate::frame::common::{ColumnData, data};

fn make(v: Vec<i16>) -> ColumnData {
	data(ValueType::Int16, Int16Array::from(v))
}

crate::plain_tests! {
	typical: vec![-1000i16, 0, 1000, 32000],
	boundary: vec![i16::MIN, -1, 0, 1, i16::MAX],
	single: 0i16,
}
