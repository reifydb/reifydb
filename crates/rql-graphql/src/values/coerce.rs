// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use thiserror::Error;

use crate::{
	TypeAt,
	compiler::compiler::LEVELS_MAX,
	document::{Argument, Type, ValueId, position::Pos, value::Value as GraphqlValue},
	schema::{
		Schema,
		types::{InputEntry, TypeShape},
	},
	values::{InputValue, Runnable, scalar::coerce_scalar},
};

#[derive(Error, Debug, Clone, PartialEq, Eq)]
#[error("expected {expected} at {pos}")]
pub struct CoerceError {
	pub expected: String,
	pub pos: Pos,
}

pub fn coerce_arguments(
	query: &Runnable<'_>,
	arguments: &[Argument],
	definitions: &[InputEntry],
	field: Pos,
) -> Result<Vec<(String, InputValue)>, CoerceError> {
	let mut values = Vec::new();
	for definition in definitions {
		let given = arguments.iter().find(|argument| argument.name.node.0 == definition.name);
		let pos = given.map_or(field, |argument| query.document().value(argument.value).pos);
		if let Some(value) = entry_value(query, definition, given.map(|argument| argument.value), pos, 0)? {
			values.push((definition.name.clone(), value));
		}
	}
	Ok(values)
}

pub(crate) fn coerce_variable(
	schema: &Schema,
	ty: &Type,
	value: &InputValue,
	levels: usize,
) -> Result<InputValue, String> {
	coerce_passed(schema, TypeAt::new(ty), value, levels)
}

pub(crate) fn coerce_default(query: &Runnable<'_>, ty: &Type, value: ValueId) -> Result<InputValue, CoerceError> {
	coerce_written(query, TypeAt::new(ty), value, 0)
}

fn entry_value(
	query: &Runnable<'_>,
	definition: &InputEntry,
	given: Option<ValueId>,
	pos: Pos,
	levels: usize,
) -> Result<Option<InputValue>, CoerceError> {
	let at = TypeAt::new(&definition.ty);
	let wrong = |expected: String| CoerceError {
		expected,
		pos,
	};
	if let Some(value) = given {
		match &query.document().value(value).node {
			GraphqlValue::Variable(name) => match query.variables.get(&name.0) {
				Some(InputValue::Null) if !at.is_nullable() => return Err(wrong(at.text())),
				Some(value) => return Ok(Some(value.clone())),
				None => {}
			},
			_ => return coerce_written(query, at, value, levels).map(Some),
		}
	}
	match missing_value(query.schema(), definition, levels) {
		Ok(value) => Ok(value),
		Err(expected) => Err(wrong(expected)),
	}
}

fn missing_value(schema: &Schema, definition: &InputEntry, levels: usize) -> Result<Option<InputValue>, String> {
	let at = TypeAt::new(&definition.ty);
	match &definition.value_by_default {
		Some(value) => coerce_passed(schema, at, value, levels).map(Some),
		None if at.is_nullable() => Ok(None),
		None => Err(format!("a value for '{}'", definition.name)),
	}
}

fn coerce_passed(schema: &Schema, at: TypeAt<'_>, value: &InputValue, levels: usize) -> Result<InputValue, String> {
	let wrong = || at.text();
	if *value == InputValue::Null {
		return if at.is_nullable() {
			Ok(InputValue::Null)
		} else {
			Err(wrong())
		};
	}
	if at.is_list() {
		let items = match value {
			InputValue::List(items) => {
				items.iter().map(|item| coerce_passed(schema, at.item(), item, levels)).collect()
			}
			single => coerce_passed(schema, at.item(), single, levels).map(|item| vec![item]),
		};
		return items.map(InputValue::List);
	}
	match (named_type(schema, at), value) {
		(TypeShape::Scalar(scalar), value) => coerce_scalar(scalar, value).ok_or_else(wrong),
		(
			TypeShape::Enum {
				values,
			},
			InputValue::String(name) | InputValue::Enum(name),
		) if values.iter().any(|value| value.name == *name) => Ok(InputValue::Enum(name.clone())),
		(
			TypeShape::InputObject {
				one_of,
				fields,
			},
			InputValue::Object(entries),
		) => {
			if levels > LEVELS_MAX {
				return Err(too_many_levels());
			}
			if let Some((name, _)) =
				entries.iter().find(|(name, _)| fields.iter().all(|field| field.name != *name))
			{
				return Err(format!("only fields of '{}', got '{name}'", at.name()));
			}
			let mut own = Vec::new();
			for field in fields {
				let value = match entries.iter().find(|(name, _)| *name == field.name) {
					Some((_, value)) => {
						let at = TypeAt::new(&field.ty);
						Some(coerce_passed(schema, at, value, levels + 1)?)
					}
					None => missing_value(schema, field, levels + 1)?,
				};
				own.extend(value.map(|value| (field.name.clone(), value)));
			}
			if *one_of && !is_one_value(&own) {
				return Err(one_field(at));
			}
			Ok(InputValue::Object(own))
		}
		_ => Err(wrong()),
	}
}

fn coerce_written(query: &Runnable<'_>, at: TypeAt<'_>, id: ValueId, levels: usize) -> Result<InputValue, CoerceError> {
	let value = query.document().value(id);
	let wrong = |expected: String| CoerceError {
		expected,
		pos: value.pos,
	};
	if levels > LEVELS_MAX {
		return Err(wrong(too_many_levels()));
	}
	match &value.node {
		GraphqlValue::Null if at.is_nullable() => Ok(InputValue::Null),
		GraphqlValue::Null => Err(wrong(at.text())),
		GraphqlValue::Variable(name) => match query.variables.get(&name.0) {
			None | Some(InputValue::Null) if !at.is_nullable() => Err(wrong(at.text())),
			passed => Ok(passed.cloned().unwrap_or(InputValue::Null)),
		},
		GraphqlValue::List(items) if at.is_list() => items
			.iter()
			.map(|item| coerce_written(query, at.item(), *item, levels))
			.collect::<Result<_, _>>()
			.map(InputValue::List),
		_ if at.is_list() => {
			coerce_written(query, at.item(), id, levels).map(|item| InputValue::List(vec![item]))
		}
		GraphqlValue::Object(entries) => match named_type(query.schema(), at) {
			TypeShape::InputObject {
				one_of,
				fields,
			} => {
				let mut own = Vec::new();
				for field in fields {
					let given = entries.iter().find(|(name, _)| name.node.0 == field.name);
					let pos = given
						.map_or(value.pos, |(_, value)| query.document().value(*value).pos);
					let given = given.map(|(_, value)| *value);
					let value = entry_value(query, field, given, pos, levels + 1)?;
					own.extend(value.map(|value| (field.name.clone(), value)));
				}
				if *one_of && !is_one_value(&own) {
					return Err(wrong(one_field(at)));
				}
				Ok(InputValue::Object(own))
			}
			_ => untyped(query, value.pos, &value.node, levels),
		},
		node => {
			let plain = untyped(query, value.pos, node, levels)?;
			coerce_passed(query.schema(), at, &plain, levels).map_err(wrong)
		}
	}
}

fn untyped(query: &Runnable<'_>, pos: Pos, node: &GraphqlValue, levels: usize) -> Result<InputValue, CoerceError> {
	if levels > LEVELS_MAX {
		return Err(CoerceError {
			expected: too_many_levels(),
			pos,
		});
	}
	let inner = |id: ValueId| {
		let value = query.document().value(id);
		untyped(query, value.pos, &value.node, levels + 1)
	};
	Ok(match node {
		GraphqlValue::Variable(name) => query.variables.get(&name.0).cloned().unwrap_or(InputValue::Null),
		GraphqlValue::Number(number) => InputValue::Number(number.clone()),
		GraphqlValue::String(text) => InputValue::String(text.clone()),
		GraphqlValue::Boolean(boolean) => InputValue::Boolean(*boolean),
		GraphqlValue::Null => InputValue::Null,
		GraphqlValue::Enum(name) => InputValue::Enum(name.0.clone()),
		GraphqlValue::List(items) => {
			InputValue::List(items.iter().map(|item| inner(*item)).collect::<Result<_, _>>()?)
		}
		GraphqlValue::Object(entries) => InputValue::Object(
			entries.iter()
				.map(|(name, value)| Ok((name.node.0.clone(), inner(*value)?)))
				.collect::<Result<_, _>>()?,
		),
	})
}

fn named_type<'a>(schema: &'a Schema, at: TypeAt<'_>) -> &'a TypeShape {
	let id = schema.find(at.name()).unwrap_or_else(|| panic!("the schema has no type '{}'", at.name()));
	&schema.entry(id).kind
}

fn is_one_value(fields: &[(String, InputValue)]) -> bool {
	matches!(fields, [(_, value)] if *value != InputValue::Null)
}

fn one_field(at: TypeAt<'_>) -> String {
	format!("exactly one field of '{}' with a value", at.name())
}

fn too_many_levels() -> String {
	format!("not more than {LEVELS_MAX} nested levels")
}
