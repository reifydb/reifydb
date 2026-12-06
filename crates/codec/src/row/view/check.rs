// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::value_type::ValueType;

use crate::{error::FieldTypeMismatch, row::shape::RowShape};

impl RowShape {
	pub fn check_field(&self, index: usize, expected: &ValueType) -> Result<(), FieldTypeMismatch> {
		let Some(field) = self.get_field(index) else {
			return Ok(());
		};
		let stored = field.constraint.get_type();
		match stored.inner_type().is_readable_as(expected.inner_type()) {
			true => Ok(()),
			false => Err(FieldTypeMismatch {
				index,
				stored,
				expected: expected.clone(),
			}),
		}
	}
}

trait StoredFieldType {
	fn is_readable_as(&self, expected: &ValueType) -> bool;
}

impl StoredFieldType for ValueType {
	fn is_readable_as(&self, expected: &ValueType) -> bool {
		match (self, expected) {
			(
				ValueType::Decimal {
					..
				},
				ValueType::Decimal {
					..
				},
			) => true,
			(
				ValueType::Option(_)
				| ValueType::Enum(_)
				| ValueType::List(_)
				| ValueType::Record(_)
				| ValueType::Tuple(_),
				_,
			) => false,
			(stored, expected) => stored == expected,
		}
	}
}
