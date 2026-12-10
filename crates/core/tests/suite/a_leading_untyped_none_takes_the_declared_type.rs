// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{internal_error, value::rows::typed_column};
use reifydb_value::fragment::Fragment;
use reifydb_value::value::{
	Value,
	value_type::{ValueType, type_spec::TypeSpec},
};

#[test]
fn a_leading_untyped_none_takes_the_declared_type() {
	// A leading untyped none must become a none of the declared type, otherwise the column loses its type.
	let (field_type, rows) = typed_column(
		Some(TypeSpec::optional(ValueType::Int32)),
		vec![Value::none(), Value::Int32(2), Value::none_of(ValueType::Int32)], &|| Fragment::internal("none"),
		|row, declared, found| internal_error!("row {} is a {}, the column is {}", row, found, declared),
	)
	.unwrap();
	assert_eq!(
		(field_type.value_type, field_type.optional),
		(ValueType::Int32, true),
		"the built column must be an optional int32"
	);
	assert_eq!(rows, vec![Value::none_of(ValueType::Int32), Value::Int32(2), Value::none_of(ValueType::Int32)]);
}
