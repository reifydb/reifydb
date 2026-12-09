// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::UInt32Array;
use reifydb_value::value::value_type::ValueType;

use crate::frame::common::{ColumnData, data};

fn make(v: Vec<u32>) -> ColumnData {
	data(ValueType::Uint32, UInt32Array::from(v))
}

crate::plain_tests! {
	typical: vec![0u32, 1, 1_000_000, u32::MAX - 1],
	boundary: vec![u32::MIN, 1, u32::MAX],
	single: 0u32,
}
