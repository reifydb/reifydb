// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::LargeStringArray;
use reifydb_value::value::value_type::ValueType;

use crate::frame::common::{ColumnData, data};

fn make(v: Vec<String>) -> ColumnData {
	data(ValueType::Utf8, LargeStringArray::from(v))
}

crate::nones_tests! {
	values: vec![
		"hello".to_string(),
		"world".to_string(),
		"".to_string(),
		"unicode: 日本語".to_string(),
		"last".to_string(),
	],
	inner_type: ValueType::Utf8,
}
