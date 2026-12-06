// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::RecordBatch;
use reifydb_core::{
	expression::Expression,
	interface::catalog::{namespace::Namespace, series::Series},
	internal_error,
};
use reifydb_rql::query::QueryPlan;
use reifydb_value::{
	error::ValueError,
	value::{column_view::ViewData, system_columns::column_view},
};

use crate::{
	error::EngineError,
	vm::instruction::dml::{coerce::series_key, columns::Failure},
};

pub(crate) fn reject_series_row_key_assignment(
	namespace: &Namespace,
	series: &Series,
	input: &QueryPlan,
) -> Result<(), ValueError> {
	let QueryPlan::Patch(patch) = input else {
		return Err(internal_error!("update of series {} has no patch at the top of its input", series.name));
	};
	let key_column = series.key.column();
	for assignment in &patch.assignments {
		let Expression::Alias(alias) = assignment else {
			continue;
		};
		let name = alias.alias.name();
		if series.tag.is_some() && name == "tag" {
			return Err(EngineError::SeriesTagImmutable {
				series: format!("{}::{}", namespace.name(), series.name),
				fragment: alias.expression.full_fragment_owned(),
			}
			.into());
		}
		if name == key_column {
			return Err(EngineError::SeriesKeyImmutable {
				series: format!("{}::{}", namespace.name(), series.name),
				column: key_column.to_string(),
				fragment: alias.expression.full_fragment_owned(),
			}
			.into());
		}
	}
	Ok(())
}

pub(crate) fn series_update_keys(
	series: &Series,
	columns: &RecordBatch,
) -> Result<(Vec<Option<u64>>, Option<Failure>), ValueError> {
	let key_column = series.key.column();
	let view = column_view(columns, key_column)?.ok_or_else(|| {
		internal_error!("update of series {} has no key column {} in its input", series.name, key_column)
	})?;
	let keys = series.key.keys_to_u64(&view);
	let failure = keys.iter().position(Option::is_none).map(|row| {
		let error = match series_key(series, &view.get_value(row)) {
			Err(error) => error,
			Ok(_) => internal_error!("update of series {} reads a row without a key", series.name),
		};
		Failure::before_columns(row, error)
	});
	Ok((keys, failure))
}

pub(crate) fn series_update_tags(
	columns: &RecordBatch,
	has_tag: bool,
	rows: usize,
) -> Result<Vec<Option<u8>>, ValueError> {
	if !has_tag {
		return Ok(vec![None; rows]);
	}
	Ok(match column_view(columns, "tag")? {
		Some(view) => match &view.data {
			ViewData::Uint8(array) => {
				(0..rows).map(|row| (!view.none_at(row)).then(|| array.value(row))).collect()
			}
			_ => vec![None; rows],
		},
		None => vec![None; rows],
	})
}
