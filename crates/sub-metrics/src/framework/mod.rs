// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Arc};

use reifydb_catalog::vtable::user::UserVTableColumn;
use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_value::{
	error::ValueError,
	params::Params,
	value::value_type::{ValueType, field::FieldType},
};

pub mod accumulator;
pub mod current;
pub mod spec;
pub mod surfaces;

pub(crate) fn surface_layout(columns: &[UserVTableColumn]) -> Result<RowLayout, ValueError> {
	RowLayout::overlay(columns.iter().map(|column| {
		let value_type = if column.undefined {
			ValueType::Option(Box::new(column.data_type.clone()))
		} else {
			column.data_type.clone()
		};
		(
			column.name.clone(),
			FieldType {
				value_type: Some(value_type),
				..FieldType::default()
			},
		)
	}))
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
