// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{Value, date::Date, value_type::ValueType};

use crate::result_set::common::{ColumnData, data};

fn make(v: Vec<Date>) -> ColumnData {
	data(ValueType::Date, v.into_iter().map(Value::Date))
}

crate::delta_rle_tests! {
	constant_stride: (0..500).map(|i| Date::from_days_since_epoch(18000 + i).unwrap()).collect::<Vec<_>>(),
	descending_stride: (0..500).rev().map(|i| Date::from_days_since_epoch(18000 + i).unwrap()).collect::<Vec<_>>(),
}
