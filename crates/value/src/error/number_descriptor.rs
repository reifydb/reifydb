// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::value::value_type::ValueType;

#[derive(Debug, Clone, PartialEq)]
pub struct NumberOutOfRangeDescriptor {
	pub namespace: Option<String>,
	pub table: Option<String>,
	pub column: Option<String>,
	pub column_type: Option<ValueType>,
}

impl NumberOutOfRangeDescriptor {
	pub fn location_string(&self) -> String {
		match (self.namespace.as_deref(), self.table.as_deref(), self.column.as_deref()) {
			(Some(s), Some(t), Some(c)) => format!("{}::{}.{}", s, t, c),
			(Some(s), Some(t), None) => format!("{}::{}", s, t),
			(None, Some(t), Some(c)) => format!("{}.{}", t, c),
			(Some(s), None, Some(c)) => format!("{}::{}", s, c),
			(Some(s), None, None) => s.to_string(),
			(None, Some(t), None) => t.to_string(),
			(None, None, Some(c)) => c.to_string(),
			(None, None, None) => "unknown location".to_string(),
		}
	}
}
