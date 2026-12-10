// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::layout::RowLayout;
use reifydb_core::internal_error;
use reifydb_evaluate::{stack::Variable, tree::row::overlay_row};
use reifydb_value::{
	error::ValueError,
	reifydb_assertions,
	value::{
		Value,
		value_type::field::FieldType,
	},
};

pub(crate) fn result_rows(names: &[&str], rows: Vec<Vec<Value>>) -> Result<Variable, ValueError> {
	if let Some(row) = rows.iter().find(|row| row.len() != names.len()) {
		return Err(internal_error!("a result row of {} values under {} column names", row.len(), names.len()));
	}
	let types: Vec<FieldType> =
		(0..names.len()).map(|index| column_type(rows.iter().map(|row| &row[index]))).collect();
	let rows = rows
		.into_iter()
		.map(|row| overlay_row(row.into_iter().zip(&types).map(|(value, ty)| value.adopt(&ty.value_type))))
		.collect::<Vec<_>>();
	let layout = RowLayout::overlay(names.iter().map(|name| name.to_string()).zip(types))?;
	reifydb_assertions! {
		layout.assert_rows(&rows);
	}
	Ok(Variable::rows(Arc::new(layout), Arc::new(rows)))
}

fn column_type<'a>(values: impl Iterator<Item = &'a Value>) -> FieldType {
	let (mut found, mut none_of, mut has_none) = (None, None, false);
	for value in values {
		match value {
			Value::None {
				inner,
			} => {
				has_none = true;
				none_of.get_or_insert_with(|| inner.clone());
			}
			other => {
				found.get_or_insert_with(|| other.get_type());
			}
		}
	}
	match (found, none_of) {
		(Some(value_type), _) => FieldType {
			optional: has_none,
			..FieldType::from(value_type)
		},
		(None, Some(inner)) => FieldType {
			optional: true,
			..FieldType::from(inner)
		},
		(None, None) => FieldType::optional_any(),
	}
}

#[cfg(test)]
mod tests;
