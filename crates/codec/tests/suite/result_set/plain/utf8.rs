// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{Value, value_type::ValueType};

use crate::result_set::common::{ColumnData, data};

fn make(v: Vec<String>) -> ColumnData {
	data(ValueType::Utf8, v.into_iter().map(Value::Utf8))
}

crate::plain_tests! {
	typical: vec!["hello".to_string(), "world".to_string(), "".to_string(), "unicode: 日本語".to_string()],
	boundary: vec!["".to_string(), "a".to_string(), "x".repeat(255)],
	single: "test".to_string(),
}
