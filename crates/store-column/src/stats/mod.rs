// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{interface::catalog::column_block::ColumnStats, value::stats::ValueRange};
use reifydb_value::{error::ValueError, value::value_type::field::FieldType};
use vortex_array::ArrayRef;
use vortex_session::VortexSession;

use crate::native::{NativeColumn, column_values};

pub fn build_range(
	array: &ArrayRef,
	field_type: &FieldType,
	session: &VortexSession,
) -> Result<Option<ValueRange>, ValueError> {
	if !ValueRange::accepts(&field_type.value_type) {
		return Ok(None);
	}
	Ok(ValueRange::build(&field_type.value_type, column_values(array, field_type, session)?))
}

pub fn build_column_stats(columns: &[NativeColumn], session: &VortexSession) -> Result<Vec<ColumnStats>, ValueError> {
	let mut stats = Vec::new();
	for column in columns {
		if let Some(range) = build_range(&column.array, &column.field_type, session)? {
			stats.push(ColumnStats {
				column: column.name.clone(),
				range,
			});
		}
	}
	Ok(stats)
}

#[cfg(test)]
mod tests;
