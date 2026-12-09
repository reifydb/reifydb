// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::UInt8Array;
use reifydb_value::value::value_type::ValueType;

use crate::frame::common::{ColumnData, data};

fn make(v: Vec<u8>) -> ColumnData {
	data(ValueType::Uint8, UInt8Array::from(v))
}

crate::nones_tests! {
	values: vec![0u8, 1, 42, 200, u8::MAX],
	inner_type: ValueType::Uint8,
}
