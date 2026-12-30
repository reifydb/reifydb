// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use reifydb_codec::row::layout::RowLayout;
use reifydb_model::flow::parameter::{DeclaredParameter, ParameterKind};
use reifydb_value::{error::ValueError, value::Value};

use crate::error::FlowParameterError;

pub fn check_parameters(
	operator: &str,
	declared: &[DeclaredParameter],
	given: HashMap<String, Value>,
	input: Option<&RowLayout>,
) -> Result<HashMap<String, Value>, ValueError> {
	let mut given: Vec<(String, Value)> = given.into_iter().collect();
	given.sort_by(|(left, _), (right, _)| left.cmp(right));
	let mut checked = HashMap::with_capacity(given.len());
	for (name, value) in given {
		let Some(parameter) = declared.iter().find(|parameter| parameter.name == name) else {
			return Err(FlowParameterError::Unknown {
				operator: operator.to_string(),
				parameter: name,
				known: declared.iter().map(|parameter| parameter.name.clone()).collect(),
			}
			.into());
		};
		if matches!(value, Value::None { .. }) {
			continue;
		}
		let check = Check {
			operator,
			parameter: &parameter.name,
			input,
		};
		checked.insert(name, check.value(parameter.kind, value)?);
	}
	for parameter in declared {
		if parameter.required && !checked.contains_key(&parameter.name) {
			return Err(FlowParameterError::Missing {
				operator: operator.to_string(),
				parameter: parameter.name.clone(),
				expected: parameter.kind,
			}
			.into());
		}
	}
	Ok(checked)
}

struct Check<'a> {
	operator: &'a str,
	parameter: &'a str,
	input: Option<&'a RowLayout>,
}

impl Check<'_> {
	fn value(&self, kind: ParameterKind, value: Value) -> Result<Value, ValueError> {
		match (kind, value) {
			(kind, Value::Any(inner)) => self.value(kind, *inner),
			(ParameterKind::List(item), Value::List(items, element)) => {
				let items = items
					.into_iter()
					.map(|value| self.value(*item, value))
					.collect::<Result<Vec<_>, ValueError>>()?;
				Ok(Value::List(items, element))
			}
			(ParameterKind::Duration, Value::Utf8(text)) => self.duration(text),
			(ParameterKind::Column, Value::Utf8(column)) => self.column(column),
			(kind, value) => self.plain(kind, value),
		}
	}

	fn plain(&self, kind: ParameterKind, value: Value) -> Result<Value, ValueError> {
		let found = value.get_type();
		let fits = match kind {
			ParameterKind::Text => found.is_utf8(),
			ParameterKind::Bool => found.is_bool(),
			ParameterKind::Integer => found.is_integer(),
			ParameterKind::Number => found.is_number(),
			ParameterKind::Duration => matches!(value, Value::Duration(_)),
			ParameterKind::Column | ParameterKind::List(_) => false,
		};
		if fits {
			return Ok(value);
		}
		Err(FlowParameterError::WrongKind {
			operator: self.operator.to_string(),
			parameter: self.parameter.to_string(),
			expected: kind,
			found,
		}
		.into())
	}

	fn duration(&self, text: String) -> Result<Value, ValueError> {
		match text.parse() {
			Ok(duration) => Ok(Value::Duration(duration)),
			Err(_) => Err(FlowParameterError::InvalidDuration {
				operator: self.operator.to_string(),
				parameter: self.parameter.to_string(),
				text,
			}
			.into()),
		}
	}

	fn column(&self, column: String) -> Result<Value, ValueError> {
		let Some(input) = self.input else {
			return Ok(Value::Utf8(column));
		};
		if input.position(&column).is_some() {
			return Ok(Value::Utf8(column));
		}
		Err(FlowParameterError::ColumnNotFound {
			operator: self.operator.to_string(),
			parameter: self.parameter.to_string(),
			column,
			columns: input.columns().iter().map(|column| column.name.clone()).collect(),
		}
		.into())
	}
}

#[cfg(test)]
mod tests;
