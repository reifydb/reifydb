// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::value::{Value, value_type::ValueType};

impl Value {
	pub fn from_any_cell(stored: Value, declared_type: Option<&ValueType>) -> Value {
		match declared_type {
			Some(ValueType::List(_) | ValueType::Record(_) | ValueType::Tuple(_)) => stored,
			_ => Value::Any(Box::new(stored)),
		}
	}
}
