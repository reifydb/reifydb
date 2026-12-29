// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{Value, value_type::ValueType};

use crate::result_set::common::{ColumnData, data};

fn make(v: Vec<u16>) -> ColumnData {
	data(ValueType::Uint16, v.into_iter().map(Value::Uint16))
}

crate::plain_tests! {
	typical: vec![0u16, 1, 1000, 65000],
	boundary: vec![u16::MIN, 1, u16::MAX],
	single: 0u16,
}
