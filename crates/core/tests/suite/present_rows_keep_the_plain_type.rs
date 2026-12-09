// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{internal_error, value::rows::typed_column};
use reifydb_value::value::{Value, value_type::ValueType};

#[test]
fn from_rows_with_a_none_row_is_optional() {
	// A none row must still make the column Option(int32), otherwise the none reads back as a value.
	let (field_type, _) = typed_column(None, vec![Value::Int32(1), Value::none()], |row, expected, found| {
		internal_error!("row {} is a {}, earlier rows typed it {}", row, found, expected)
	})
	.unwrap();

	assert_eq!(field_type.value_type, Some(ValueType::Option(Box::new(ValueType::Int32))));
}
