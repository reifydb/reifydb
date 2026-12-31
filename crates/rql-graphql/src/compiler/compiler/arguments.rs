// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::sort::SortDirection;
use reifydb_value::value::Value;

use crate::{
	compiler::compiler::{CompilerError, LEVELS_MAX, quoted},
	document::{executable::Field, position::Positioned, value::Value as GraphqlValue},
	schema::types::{EnumEntry, EnumOrigin, FieldEntry, Filter, InputEntry, ObjectEntry, Operator, TypeShape},
	values::{
		InputValue, Runnable,
		given::{Given, GivenNode},
		scalar::column_value,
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

pub(crate) fn find_argument<'a>(
	query: &'a Runnable<'a>,
	field: &Positioned<Field>,
	entry: &FieldEntry,
	name: &str,
) -> Option<Given<'a>> {
	entry.arguments.iter().find(|definition| definition.name == name)?;
	let argument = field.node.arguments.iter().find(|argument| argument.name.node.0 == name)?;
	Given::new(query, argument.value).filter(|value| !value.is_null())
}

struct FilterReader<'a> {
	query: &'a Runnable<'a>,
	object: &'a ObjectEntry,
	fields: &'a [InputEntry],
	params: &'a mut ParamList,
}

pub(crate) fn read_arguments(
	query: &Runnable<'_>,
	field: &Positioned<Field>,
	entry: &FieldEntry,
	object: &ObjectEntry,
	params: &mut ParamList,
) -> Result<Arguments, CompilerError> {
	let find = |name: &str| {
		let argument = field.node.arguments.iter().find(|argument| argument.name.node.0 == name)?;
		let definition = entry.arguments.iter().find(|definition| definition.name == name)?;
		Some((Given::new(query, argument.value)?, definition, argument.name.pos))
	};
	let find_value = |name: &str| find(name).filter(|(value, _, _)| !value.is_null());

	let filter = match find_value("where") {
		Some((value, definition, _)) => {
			let TypeShape::InputObject {
				fields,
				..
			} = shape_of(query, definition)
			else {
				unreachable!("the filter of a read is an input object");
			};
			let mut reader = FilterReader {
				query,
				object,
				fields,
				params,
			};
			reader.filter(value, 1)?
		}
		None => None,
	};
	let direction = match find_value("orderDirection") {
		Some((value, definition, pos)) => {
			Some((enum_entry(query, definition, &value, "asc or desc")?.name == "desc", pos))
		}
		None => None,
	};
	let sort = match (find_value("orderBy"), direction) {
		(Some((value, definition, _)), direction) => {
			let column = enum_entry(query, definition, &value, "the name of a column")?;
			let EnumOrigin::SortColumn(column) = column.origin else {
				unreachable!("'{}' in the sort of a read is no column", column.name);
			};
			Some(Sort {
				column: object.columns[column].filter_as.clone(),
				direction: match direction {
					Some((true, _)) => SortDirection::Desc,
					_ => SortDirection::Asc,
				},
			})
		}
		(None, Some((_, pos))) => {
			return Err(CompilerError::WrongValue {
				expected: "the argument 'orderBy' for the direction".to_string(),
				pos,
			});
		}
		(None, None) => None,
	};
	let count = |name: &str| find_value(name).map(|(value, _, _)| read_count(&value)).transpose();

	Ok(Arguments {
		filter,
		sort,
		skip: count("skip")?.unwrap_or(0),
		first: count("first")?,
	})
}

impl<'a> FilterReader<'a> {
	fn filter(&mut self, value: Given<'a>, levels: usize) -> Result<Option<String>, CompilerError> {
		if levels > LEVELS_MAX {
			return Err(CompilerError::TooManyLevels {
				max: LEVELS_MAX,
				pos: value.pos,
			});
		}
		let mut parts = Vec::new();
		for (name, value) in value.entries(self.query) {
			let field = self.fields.iter().find(|field| field.name == name);
			let field =
				field.unwrap_or_else(|| panic!("the checks accept only known filters, got '{name}'"));
			match field.filter {
				Some(filter) => parts.push(self.condition(field, filter, value)?),
				None => parts.extend(self.list(name, value, levels)?),
			}
		}
		Ok((!parts.is_empty()).then(|| parts.join(" and ")))
	}

	fn list(&mut self, operator: &str, value: Given<'a>, levels: usize) -> Result<Option<String>, CompilerError> {
		let items = value.items(self.query);
		if value.is_null() || items.is_empty() {
			return Err(wrong_value("a list with at least one filter", &value));
		}
		let mut parts = Vec::new();
		let mut takes_all = false;
		for item in items {
			match self.filter(item, levels + 1)? {
				Some(filter) => parts.push(format!("({filter})")),
				None => takes_all = true,
			}
		}
		if parts.is_empty() || (takes_all && operator == "or") {
			return Ok(None);
		}
		Ok(Some(format!("({})", parts.join(&format!(" {operator} ")))))
	}

	fn condition(&mut self, field: &InputEntry, filter: Filter, value: Given<'a>) -> Result<String, CompilerError> {
		let column = &self.object.columns[filter.column];
		let ident = quoted(&column.filter_as);
		let is_series_tag = column.is_series_tag();
		let operator = match filter.operator {
			Operator::Equal if value.is_null() => return Ok(format!("is::none({ident})")),
			Operator::NotEqual if value.is_null() => return Ok(format!("(not is::none({ident}))")),
			Operator::In if value.is_null() => return Err(wrong_value("a list of values", &value)),
			Operator::In => return self.one_of(field, filter, &ident, value),
			Operator::Equal if is_series_tag => "in",
			Operator::NotEqual if is_series_tag => "not in",
			Operator::Equal => "==",
			Operator::NotEqual => "!=",
			Operator::Greater => ">",
			Operator::GreaterOrEqual => ">=",
			Operator::Less => "<",
			Operator::LessOrEqual => "<=",
		};
		let value = self.value(field, filter, &value)?;
		let value = match is_series_tag {
			true => Value::list_literal(vec![value]),
			false => value,
		};
		Ok(format!("{ident} {operator} {}", self.params.push(value)))
	}

	fn one_of(
		&mut self,
		field: &InputEntry,
		filter: Filter,
		ident: &str,
		value: Given<'a>,
	) -> Result<String, CompilerError> {
		let (nulls, items): (Vec<_>, Vec<_>) = value.items(self.query).into_iter().partition(Given::is_null);
		let values = items.iter().map(|item| self.value(field, filter, item)).collect::<Result<Vec<_>, _>>()?;
		if !nulls.is_empty() && values.is_empty() {
			return Ok(format!("is::none({ident})"));
		}
		let list = self.params.push(Value::list_literal(values));
		Ok(match nulls.is_empty() {
			true => format!("{ident} in {list}"),
			false => format!("(is::none({ident}) or {ident} in {list})"),
		})
	}

	fn value(&self, field: &InputEntry, filter: Filter, value: &Given<'a>) -> Result<Value, CompilerError> {
		if matches!(shape_of(self.query, field), TypeShape::Enum { .. }) {
			let entry = enum_entry(self.query, field, value, &field.ty.name.0)?;
			let EnumOrigin::Tag(tag) = entry.origin else {
				unreachable!("'{}' in the filter of a column has no number", entry.name);
			};
			return Ok(Value::Uint8(tag));
		}
		let ty = &self.object.columns[filter.column].ty;
		column_value(ty, value).ok_or_else(|| wrong_value(&format!("a value of the type {ty}"), value))
	}
}

fn shape_of<'a>(query: &Runnable<'a>, definition: &InputEntry) -> &'a TypeShape {
	let schema = query.schema();
	let name = &definition.ty.name.0;
	&schema.entry(schema.find(name).unwrap_or_else(|| panic!("the schema has no type '{name}'"))).kind
}

fn enum_entry<'a>(
	query: &Runnable<'a>,
	definition: &InputEntry,
	value: &Given<'_>,
	expected: &str,
) -> Result<&'a EnumEntry, CompilerError> {
	let TypeShape::Enum {
		values,
	} = shape_of(query, definition)
	else {
		unreachable!("'{}' is no enum", definition.ty.name.0);
	};
	let name = match value.node {
		GivenNode::Written(GraphqlValue::Enum(name)) => &name.0,
		GivenNode::Passed(InputValue::Enum(name)) => name,
		_ => return Err(wrong_value(expected, value)),
	};
	values.iter().find(|entry| entry.name == *name).ok_or_else(|| wrong_value(expected, value))
}

pub(crate) fn read_count(value: &Given<'_>) -> Result<u64, CompilerError> {
	match value.node {
		GivenNode::Written(GraphqlValue::Number(number)) | GivenNode::Passed(InputValue::Number(number)) => {
			number.parse().ok()
		}
		_ => None,
	}
	.ok_or_else(|| wrong_value("a whole number from 0 to 2147483647", value))
}

pub(crate) fn wrong_value(expected: &str, value: &Given<'_>) -> CompilerError {
	CompilerError::WrongValue {
		expected: expected.to_string(),
		pos: value.pos,
	}
}
