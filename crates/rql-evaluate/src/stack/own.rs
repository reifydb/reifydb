// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{Value, value_type::field::FieldType};

pub(crate) fn own_typed(value: Value) -> (Value, FieldType) {
	let value = type_as_any(value);
	let field_type = FieldType {
		optional: value.is_none(),
		..FieldType::from(value.get_type())
	};
	(value, field_type)
}

pub(crate) fn type_as_any(value: Value) -> Value {
	match value {
		Value::Type(_) => Value::Any(Box::new(value)),
		other => other,
	}
}
