// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::slice;

use reifydb_codec::{constraint::decode_type_constraint_info, reader::Reader};
use reifydb_sdk::flow::extern_c::wire::schema::ExternCOperatorColumns;
use reifydb_value::value::constraint::TypeConstraint;

use crate::loader::extern_c::buffer_to_string;

#[derive(Debug, Clone)]
pub struct ColumnInfo {
	pub name: String,
	pub field_type: TypeConstraint,
	pub description: String,
	pub dictionary_of: Option<String>,
}

/// # Safety
/// `columns` must address `column_count` initialized `ExternCOperatorColumn`, each with buffers valid for the
/// duration of the call.
pub unsafe fn extract_column_defs(column_defs: &ExternCOperatorColumns) -> Vec<ColumnInfo> {
	if column_defs.columns.is_null() || column_defs.column_count == 0 {
		return Vec::new();
	}

	let mut columns = Vec::with_capacity(column_defs.column_count);
	for i in 0..column_defs.column_count {
		// SAFETY: i < column_count and the pointer is non-null, so this stays inside the array.
		let col = unsafe { &*column_defs.columns.add(i) };

		assert!(!col.type_constraint.ptr.is_null(), "extern-C operator column carries no type constraint");
		// SAFETY: the pointer is non-null and the buffer belongs to `col`, whose validity the caller
		// guarantees.
		let type_constraint =
			unsafe { slice::from_raw_parts(col.type_constraint.ptr, col.type_constraint.len) };
		let field_type = decode_type_constraint_info(&mut Reader::new(type_constraint))
			.unwrap_or_else(|error| panic!("invalid extern-C operator column type constraint: {error}"));

		// SAFETY: both buffers belong to `col`, whose validity the caller guarantees.
		columns.push(ColumnInfo {
			name: unsafe { buffer_to_string(&col.name) },
			field_type,
			description: unsafe { buffer_to_string(&col.description) },
			// SAFETY: the buffer belongs to `col`, whose validity the caller guarantees.
			dictionary_of: (!col.dictionary_of.ptr.is_null())
				.then(|| unsafe { buffer_to_string(&col.dictionary_of) }),
		});
	}

	columns
}
