// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::value_type::field::FieldType;

use crate::tree::Layout;

impl Layout<'_> {
	pub(crate) fn of_columns(columns: Vec<(String, FieldType)>) -> Self {
		Layout::of_operands(
			columns.into_iter()
				.map(|(name, field_type)| {
					let untyped = field_type.none_only;
					(name, field_type, untyped)
				})
				.collect(),
		)
	}
}
