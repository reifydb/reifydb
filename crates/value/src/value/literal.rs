// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::value::{
	Value,
	value_type::{ValueType, type_spec::TypeSpec},
};

impl Value {
	pub fn list_literal(items: Vec<Value>) -> Self {
		let element = Value::list_literal_element(&items);
		Value::list(items, element)
	}

	pub fn record_literal(fields: Vec<(String, Value)>) -> Self {
		let types = fields.iter().map(|(name, value)| (name.clone(), value.literal_spec())).collect();
		Value::record(fields, types)
	}

	pub fn tuple_literal(items: Vec<Value>) -> Self {
		let types = items.iter().map(Value::literal_spec).collect();
		Value::tuple(items, types)
	}

	fn literal_spec(&self) -> TypeSpec {
		TypeSpec {
			value_type: match self {
				Value::Type(_) => ValueType::Any,
				value => value.get_type(),
			},
			optional: self.is_none(),
		}
	}

	pub fn list_literal_element(items: &[Value]) -> TypeSpec {
		let typed = items.iter().filter(|item| !(item.is_none() && item.get_type() == ValueType::Any));
		TypeSpec {
			value_type: ValueType::list_element_of(typed.map(|item| item.literal_spec().value_type)),
			optional: items.iter().any(Value::is_none),
		}
	}
}
