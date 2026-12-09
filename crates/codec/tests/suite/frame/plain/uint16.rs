// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::UInt16Array;
use reifydb_value::value::value_type::ValueType;

use crate::frame::common::{ColumnData, data};

fn make(v: Vec<u16>) -> ColumnData {
	data(ValueType::Uint16, UInt16Array::from(v))
}

crate::plain_tests! {
	typical: vec![0u16, 1, 1000, 65000],
	boundary: vec![u16::MIN, 1, u16::MAX],
	single: 0u16,
}
