// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Arc};

use reifydb_catalog::vtable::user::UserVTableColumn;
use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_value::{error::ValueError, params::Params};

pub mod accumulator;
pub mod current;
pub mod spec;
pub mod surfaces;

pub(crate) fn surface_layout(columns: &[UserVTableColumn]) -> Result<RowLayout, ValueError> {
	RowLayout::overlay(columns.iter().map(|column| (column.name.clone(), column.field_type())))
}

pub(crate) fn snapshot_rows(layout: &RowLayout, rows: &[Row]) -> Vec<Params> {
	rows.iter()
		.map(|row| {
			Params::Named(Arc::new(
				layout.columns()
					.iter()
					.map(|column| column.name.clone())
					.zip(layout.values(row))
					.collect::<HashMap<_, _>>(),
			))
		})
		.collect()
}
