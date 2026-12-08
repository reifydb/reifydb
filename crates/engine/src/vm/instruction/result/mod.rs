// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::layout::RowLayout;
use reifydb_core::internal_error;
use reifydb_evaluate::stack::Variable;
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		value_type::{ValueType, field::FieldType},
	},
};

use crate::vm::volcano::layout::overlay_row;

pub(crate) fn result_rows(names: &[&str], rows: Vec<Vec<Value>>) -> Result<Variable, ValueError> {
	if let Some(row) = rows.iter().find(|row| row.len() != names.len()) {
		return Err(internal_error!("a result row of {} values under {} column names", row.len(), names.len()));
	}
	let layout = RowLayout::overlay(
		names.iter()
			.enumerate()
			.map(|(index, name)| (name.to_string(), column_type(rows.iter().map(|row| &row[index])))),
	)?;
	Ok(Variable::rows(Arc::new(layout), Arc::new(rows.into_iter().map(overlay_row).collect())))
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
		(Some(value_type), _) if has_none => FieldType::from(ValueType::Option(Box::new(value_type))),
		(Some(value_type), _) => FieldType::from(value_type),
		(None, Some(ValueType::Any)) | (None, None) => FieldType::default(),
		(None, Some(inner)) => FieldType::from(ValueType::Option(Box::new(inner))),
	}
}

#[cfg(test)]
mod tests;
