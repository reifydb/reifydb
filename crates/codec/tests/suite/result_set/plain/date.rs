// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{Value, date::Date, value_type::ValueType};

use crate::result_set::common::{ColumnData, data};

fn make(v: Vec<Date>) -> ColumnData {
	data(ValueType::Date, v.into_iter().map(Value::Date))
}

crate::plain_tests! {
	typical: vec![
		Date::from_days_since_epoch(0).unwrap(),
		Date::from_days_since_epoch(18000).unwrap(),
		Date::from_days_since_epoch(-1000).unwrap(),
	],
	boundary: vec![
		Date::from_days_since_epoch(-100_000).unwrap(),
		Date::from_days_since_epoch(0).unwrap(),
		Date::from_days_since_epoch(100_000).unwrap(),
	],
	single: Date::from_days_since_epoch(0).unwrap(),
}
