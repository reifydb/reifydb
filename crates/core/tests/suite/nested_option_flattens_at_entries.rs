// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{internal_error, value::rows::typed_column};
use reifydb_value::value::{Value, value_type::ValueType};

fn optional_int32() -> ValueType {
	ValueType::Option(Box::new(ValueType::Int32))
}

#[test]
fn a_builder_for_a_nested_option_type_builds_one_nullable_layer() {
	// A nested option type must build one layer, and a leading none must stay a none row in it.
	let (field_type, rows) = typed_column(
		Some(ValueType::Option(Box::new(optional_int32()))),
		vec![Value::none(), Value::Int32(2), Value::none_of(ValueType::Int32)],
		|row, declared, found| internal_error!("row {} is a {}, the column is {}", row, found, declared),
	)
	.unwrap();
	assert_eq!(
		field_type.value_type,
		Some(optional_int32()),
		"the built column must carry exactly one option layer"
	);
	assert_eq!(rows, vec![Value::none_of(ValueType::Int32), Value::Int32(2), Value::none_of(ValueType::Int32)]);
}
