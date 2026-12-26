// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{interface::catalog::column::Column, sort::SortDirection};
use reifydb_value::value::Value;

use crate::{
	compiler::compiler::{
		CompilerError, LEVELS_MAX,
		resolve::{ReadObject, quoted},
		value::literal_value,
	},
	document::{
		Document, ValueId,
		executable::Field,
		position::{Pos, Positioned},
		value::{Name, Value as GraphqlValue},
	},
};

pub(crate) struct Arguments {
	pub filter: Option<String>,
	pub sort: Option<Sort>,
	pub skip: u64,
	pub first: Option<u64>,
}

pub(crate) struct Sort {
	pub column: String,
	pub direction: SortDirection,
}

#[derive(Default)]
pub(crate) struct ParamList(Vec<(String, Value)>);

impl ParamList {
	pub(crate) fn push(&mut self, value: Value) -> String {
		let name = format!("p{}", self.0.len());
		let variable = format!("${name}");
		self.0.push((name, value));
		variable
	}

	pub(crate) fn into_params(self) -> Vec<(String, Value)> {
		self.0
	}
}

pub(crate) fn read_arguments(
	document: &Document,
	field: &Positioned<Field>,
	object: &ReadObject,
	params: &mut ParamList,
) -> Result<Arguments, CompilerError> {
	let arguments = &field.node.arguments;
	for (index, argument) in arguments.iter().enumerate() {
		let name = &argument.name;
		if !matches!(name.node.0.as_str(), "where" | "orderBy" | "orderDirection" | "skip" | "first") {
			return Err(unknown_argument(name));
		}
		if arguments[..index].iter().any(|earlier| earlier.name.node == name.node) {
			return Err(wrong_value(format!("the argument '{}' only once", name.node.0), name.pos));
		}
	}
	let find = |name: &str| arguments.iter().find(|argument| argument.name.node.0 == name);

	let filter = match find("where") {
		Some(argument) => read_filter(document, argument.value, object, params, 1)?,
		None => None,
	};
	let sort = match (find("orderBy"), find("orderDirection")) {
		(Some(column), direction) => Some(Sort {
			column: read_sort_column(document.value(column.value), object)?,
			direction: match direction {
				Some(direction) => read_direction(document.value(direction.value))?,
				None => SortDirection::Asc,
			},
		}),
		(None, Some(direction)) => {
			return Err(wrong_value("the argument 'orderBy' for the direction", direction.name.pos));
		}
		(None, None) => None,
	};
	let skip = match find("skip") {
		Some(argument) => read_count(document.value(argument.value))?,
		None => 0,
	};
	let first = match find("first") {
		Some(argument) => Some(read_count(document.value(argument.value))?),
		None => None,
	};
	if let (Some(argument), Some(first)) = (find("skip"), first)
		&& skip.checked_add(first).is_none()
	{
		return Err(wrong_value(
			"'skip' and 'first' to fit into 64 bits together",
			document.value(argument.value).pos,
		));
	}

	Ok(Arguments {
		filter,
		sort,
		skip,
		first,
	})
}

pub(crate) fn unknown_argument(name: &Positioned<Name>) -> CompilerError {
	CompilerError::UnknownArgument {
		argument: name.node.0.clone(),
		pos: name.pos,
	}
}

fn wrong_value(expected: impl Into<String>, pos: Pos) -> CompilerError {
	CompilerError::WrongValue {
		expected: expected.into(),
		pos,
	}
}

fn read_count(value: &Positioned<GraphqlValue>) -> Result<u64, CompilerError> {
	match &value.node {
		GraphqlValue::Number(number) => number.parse().ok(),
		_ => None,
	}
	.ok_or_else(|| wrong_value("a whole number from 0 to 18446744073709551615", value.pos))
}

fn read_sort_column(value: &Positioned<GraphqlValue>, object: &ReadObject) -> Result<String, CompilerError> {
	let GraphqlValue::Enum(name) = &value.node else {
		return Err(wrong_value("the name of a column without quotes", value.pos));
	};
	match find_column(object, &name.0) {
		Some(column) => Ok(column.name.clone()),
		None => Err(CompilerError::UnknownField {
			field: name.0.clone(),
			pos: value.pos,
		}),
	}
}

fn read_direction(value: &Positioned<GraphqlValue>) -> Result<SortDirection, CompilerError> {
	match &value.node {
		GraphqlValue::Enum(name) if name.0 == "asc" => Ok(SortDirection::Asc),
		GraphqlValue::Enum(name) if name.0 == "desc" => Ok(SortDirection::Desc),
		_ => Err(wrong_value("asc or desc", value.pos)),
	}
}

fn find_column<'a>(object: &'a ReadObject, name: &str) -> Option<&'a Column> {
	object.columns().iter().find(|column| column.name == name)
}

fn read_filter(
	document: &Document,
	value: ValueId,
	object: &ReadObject,
	params: &mut ParamList,
	levels: usize,
) -> Result<Option<String>, CompilerError> {
	let value = document.value(value);
	if levels > LEVELS_MAX {
		return Err(CompilerError::TooManyLevels {
			max: LEVELS_MAX,
			pos: value.pos,
		});
	}
	let GraphqlValue::Object(fields) = &value.node else {
		return Err(wrong_value("an object with filters", value.pos));
	};
	let mut parts = Vec::new();
	for (name, value) in fields {
		let key = name.node.0.as_str();
		if find_column(object, key).is_none() && matches!(key, "and" | "or") {
			parts.extend(read_filter_list(document, *value, object, params, levels, key)?);
		} else {
			parts.push(read_condition(document, name, *value, object, params)?);
		}
	}
	Ok((!parts.is_empty()).then(|| parts.join(" and ")))
}

fn read_filter_list(
	document: &Document,
	value: ValueId,
	object: &ReadObject,
	params: &mut ParamList,
	levels: usize,
	operator: &str,
) -> Result<Option<String>, CompilerError> {
	let value = document.value(value);
	let items = match &value.node {
		GraphqlValue::List(items) if !items.is_empty() => items,
		_ => return Err(wrong_value("a list with at least one filter", value.pos)),
	};
	let mut parts = Vec::new();
	let mut takes_all = false;
	for item in items {
		match read_filter(document, *item, object, params, levels + 1)? {
			Some(filter) => parts.push(format!("({filter})")),
			None => takes_all = true,
		}
	}
	if parts.is_empty() || (takes_all && operator == "or") {
		return Ok(None);
	}
	Ok(Some(format!("({})", parts.join(&format!(" {operator} ")))))
}

fn read_condition(
	document: &Document,
	name: &Positioned<Name>,
	value: ValueId,
	object: &ReadObject,
	params: &mut ParamList,
) -> Result<String, CompilerError> {
	let (column, operator) = split_operator(object, name)?;
	let ident = quoted(&column.name)?;
	let value = document.value(value);
	let is_null = value.node == GraphqlValue::Null;
	match (operator, &value.node) {
		("==", _) if is_null => Ok(format!("is::none({ident})")),
		("!=", _) if is_null => Ok(format!("(not is::none({ident}))")),
		("in", GraphqlValue::List(items)) => {
			let items = items.iter().map(|item| document.value(*item)).collect::<Vec<_>>();
			let holds_null = items.iter().any(|item| item.node == GraphqlValue::Null);
			let values = items
				.into_iter()
				.filter(|item| item.node != GraphqlValue::Null)
				.map(|item| literal_value(item, column))
				.collect::<Result<Vec<_>, _>>()?;
			if holds_null && values.is_empty() {
				return Ok(format!("is::none({ident})"));
			}
			let list = params.push(Value::list_literal(values));
			if holds_null {
				Ok(format!("(is::none({ident}) or {ident} in {list})"))
			} else {
				Ok(format!("{ident} in {list}"))
			}
		}
		("in", _) => Err(wrong_value("a list of values", value.pos)),
		_ => Ok(format!("{ident} {operator} {}", params.push(literal_value(value, column)?))),
	}
}

fn split_operator<'a>(
	object: &'a ReadObject,
	name: &Positioned<Name>,
) -> Result<(&'a Column, &'static str), CompilerError> {
	let key = name.node.0.as_str();
	if let Some(column) = find_column(object, key) {
		return Ok((column, "=="));
	}
	[("_gte", ">="), ("_lte", "<="), ("_gt", ">"), ("_lt", "<"), ("_not", "!="), ("_in", "in")]
		.into_iter()
		.find_map(|(ending, operator)| Some((find_column(object, key.strip_suffix(ending)?)?, operator)))
		.ok_or_else(|| CompilerError::UnknownField {
			field: key.to_string(),
			pos: name.pos,
		})
}
