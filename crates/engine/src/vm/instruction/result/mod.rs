// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::layout::RowLayout;
use reifydb_core::internal_error;
use reifydb_rql_evaluate::{stack::Variable, tree::row::overlay_row};
use reifydb_value::{
	error::ValueError,
	reifydb_assertions,
	value::{
		Value,
		value_type::{ValueType, field::FieldType},
	},
};

pub(crate) fn result_rows(names: &[&str], rows: Vec<Vec<Value>>) -> Result<Variable, ValueError> {
	if let Some(row) = rows.iter().find(|row| row.len() != names.len()) {
		return Err(internal_error!("a result row of {} values under {} column names", row.len(), names.len()));
	}
	let types: Vec<FieldType> = (0..names.len())
		.map(|index| {
			let mut seen = SeenTypes::default();
			for row in &rows {
				seen.add(&row[index]);
			}
			seen.into_field_type()
		})
		.collect();
	let rows = rows
		.into_iter()
		.map(|row| {
			Ok(overlay_row(
				row.into_iter()
					.zip(&types)
					.map(|(value, ty)| value.adopt(&ty.value_type))
					.collect::<Result<Vec<_>, ValueError>>()?,
			))
		})
		.collect::<Result<Vec<_>, ValueError>>()?;
	let layout = RowLayout::overlay(names.iter().map(|name| name.to_string()).zip(types))?;
	reifydb_assertions! {
		layout.assert_rows(&rows);
	}
	Ok(Variable::rows(Arc::new(layout), Arc::new(rows)))
}

#[derive(Default)]
struct SeenTypes {
	found: Option<ValueType>,
	none_of: Option<ValueType>,
	has_none: bool,
}

impl SeenTypes {
	fn add(&mut self, value: &Value) {
		match value {
			Value::None {
				inner,
			} => {
				self.has_none = true;
				self.none_of.get_or_insert_with(|| inner.clone());
			}
			other => {
				let value_type = other.get_type();
				self.found = Some(match self.found.take() {
					Some(
						widest @ ValueType::Decimal {
							..
						},
					) if matches!(value_type, ValueType::Decimal { .. }) => ValueType::promote(widest, value_type),
					Some(first) => first,
					None => value_type,
				});
			}
		}
	}

	fn into_field_type(self) -> FieldType {
		match (self.found, self.none_of) {
			(Some(value_type), _) => FieldType {
				optional: self.has_none,
				..FieldType::from(value_type)
			},
			(None, Some(inner)) => FieldType {
				optional: true,
				..FieldType::from(inner)
			},
			(None, None) => FieldType::optional_any(),
		}
	}
}

#[cfg(test)]
mod tests;
