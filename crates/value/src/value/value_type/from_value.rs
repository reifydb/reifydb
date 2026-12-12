// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::value::{Value, value_type::ValueType};

impl From<&Value> for ValueType {
	fn from(value: &Value) -> Self {
		value.get_type()
	}
}
