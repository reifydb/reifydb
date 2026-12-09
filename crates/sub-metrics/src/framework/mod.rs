// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Arc};

use arrow_array::RecordBatch;
use reifydb_value::{
	error::ValueError,
	params::Params,
	value::{column_view::ColumnView, system_columns::user_columns},
};

pub mod accumulator;
pub mod current;
pub mod spec;
pub mod surfaces;

pub(crate) fn snapshot_rows(columns: &RecordBatch) -> Result<Vec<Params>, ValueError> {
	let views = user_columns(columns)
		.map(|(field, array)| Ok((field.name().clone(), ColumnView::try_from((array, field.as_ref()))?)))
		.collect::<Result<Vec<_>, ValueError>>()?;
	Ok((0..columns.num_rows())
		.map(|row| {
			Params::Named(Arc::new(
				views.iter().map(|(name, view)| (name.clone(), view.get_value(row))).collect::<HashMap<_, _>>(),
			))
		})
		.collect())
}
