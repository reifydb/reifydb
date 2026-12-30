// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::layout::names::NameLookup;
use reifydb_engine_api::error::EngineError;
use reifydb_model::interface::catalog::column::Column;
use reifydb_value::{error::ValueError, fragment::Fragment, params::Params, value::Value};

use super::coerce::RowCoercer;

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
	coerce_params(&segment, rows, &mut coerced)?;
	Ok(coerced)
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

	let known = NameLookup::new(columns.iter().map(|column| column.name.as_str()));
	for params in rows {
		if let Params::Named(map) = params {
			for name in map.keys() {
				if !(known.contains(name) || (segment.tagged && name == TAG)) {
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
