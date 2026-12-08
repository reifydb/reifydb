// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::RecordBatch;
use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_core::interface::catalog::column::Column;
use reifydb_routine_abi::value_call::split_batch;
use reifydb_value::{error::ValueError, fragment::Fragment, params::Params, value::Value};

use super::coerce::RowCoercer;
use crate::{error::EngineError, vm::instruction::dml::columns::input_slots};

const TAG: &str = "tag";

struct Segment<'a> {
	columns: &'a [Column],
	tagged: bool,
	source_name: &'a str,
	coercer: &'a RowCoercer,
}

#[derive(Default)]
pub(crate) struct CoercedRows {
	pub(crate) rows: Vec<Vec<Value>>,
	pub(crate) tags: Vec<Value>,
}

pub(crate) fn coerce_rows(
	rows: &[Params],
	batches: &[(usize, RecordBatch)],
	columns: &[Column],
	tagged: bool,
	source_name: &str,
	coercer: &RowCoercer,
) -> Result<CoercedRows, ValueError> {
	let segment = Segment {
		columns,
		tagged,
		source_name,
		coercer,
	};
	let mut coerced = CoercedRows::default();
	let mut taken = 0;
	for (at, batch) in batches {
		coerce_params(&segment, &rows[taken..*at], &mut coerced)?;
		taken = *at;
		let (layout, batch_rows) = split_batch(batch)?;
		coerce_batch_rows(&segment, &layout, &batch_rows, &mut coerced)?;
	}
	coerce_params(&segment, &rows[taken..], &mut coerced)?;
	Ok(coerced)
}

fn coerce_batch_rows(
	segment: &Segment<'_>,
	layout: &RowLayout,
	rows: &[Row],
	coerced: &mut CoercedRows,
) -> Result<(), ValueError> {
	if rows.is_empty() {
		return Ok(());
	}
	let slots = input_slots(layout, segment.columns);
	for row in rows {
		let first_row = coerced.rows.len();
		let mut values = Vec::with_capacity(segment.columns.len());
		for (column, slot) in segment.columns.iter().zip(&slots) {
			values.push(match slot {
				Some(slot) => segment.coercer.coerce(
					row.value(*slot),
					column,
					segment.source_name,
					first_row,
				)?,
				None => Value::none(),
			});
		}
		coerced.rows.push(values);
	}

	if let Some(column) = layout.columns().iter().find(|column| {
		!(segment.columns.iter().any(|c| c.name == column.name) || (segment.tagged && column.name == TAG))
	}) {
		return Err(EngineError::BulkInsertColumnNotFound {
			fragment: Fragment::None,
			table_name: segment.source_name.to_string(),
			column: column.name.clone(),
		}
		.into());
	}

	if segment.tagged {
		let tag = layout.columns().iter().find(|column| column.name == TAG).map(|column| column.slot);
		for row in rows {
			coerced.tags.push(match tag {
				Some(slot) => row.value(slot),
				None => Value::none(),
			});
		}
	}
	Ok(())
}

fn coerce_params(segment: &Segment<'_>, rows: &[Params], coerced: &mut CoercedRows) -> Result<(), ValueError> {
	let columns = segment.columns;
	let num_cols = columns.len();
	let too_many = rows.iter().position(|params| matches!(params, Params::Ordinal(vals) if vals.len() > num_cols));
	for params in &rows[..too_many.unwrap_or(rows.len())] {
		let row = coerced.rows.len();
		let values = match params {
			Params::Named(map) => columns
				.iter()
				.map(|column| {
					let value = map.get(&column.name).cloned().unwrap_or(Value::none());
					segment.coercer.coerce(value, column, segment.source_name, row)
				})
				.collect::<Result<Vec<_>, ValueError>>()?,
			Params::Ordinal(vals) => columns
				.iter()
				.enumerate()
				.map(|(index, column)| {
					let value = vals.get(index).cloned().unwrap_or(Value::none());
					segment.coercer.coerce(value, column, segment.source_name, row)
				})
				.collect::<Result<Vec<_>, ValueError>>()?,
			Params::None => vec![Value::none(); num_cols],
		};
		coerced.rows.push(values);
	}
	if let Some(Params::Ordinal(vals)) = too_many.map(|row| &rows[row]) {
		return Err(EngineError::BulkInsertTooManyValues {
			fragment: Fragment::None,
			expected: num_cols,
			actual: vals.len(),
		}
		.into());
	}

	for params in rows {
		if let Params::Named(map) = params {
			for name in map.keys() {
				if !(columns.iter().any(|c| &c.name == name) || (segment.tagged && name == TAG)) {
					return Err(EngineError::BulkInsertColumnNotFound {
						fragment: Fragment::None,
						table_name: segment.source_name.to_string(),
						column: name.to_string(),
					}
					.into());
				}
			}
		}
	}

	if segment.tagged {
		for params in rows {
			coerced.tags.push(match params {
				Params::Named(map) => map.get(TAG).cloned().unwrap_or(Value::none()),
				_ => Value::none(),
			});
		}
	}
	Ok(())
}
