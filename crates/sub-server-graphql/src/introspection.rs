// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_graphql::{
	compiler::compiler::plan::MetaField,
	document::{Type, service::DirectiveLocation},
	schema::{
		Schema,
		types::{DirectiveEntry, EnumEntry, FieldEntry, FieldOrigin, InputEntry, Scalar, TypeEntry, TypeShape},
	},
	values::InputValue,
};
use reifydb_value::value::Value;

use crate::read::{Answer, Node, ReadStop, size::AnswerSize};

#[derive(Clone, Copy)]
struct TypePart<'a> {
	ty: &'a Type,
	depth: usize,
	required: bool,
}

#[derive(Clone, Copy)]
enum Item<'a> {
	Schema,
	Named(&'a TypeEntry),
	Part(TypePart<'a>),
	Field(&'a FieldEntry),
	Input(&'a InputEntry),
	EnumValue(&'a EnumEntry),
	Directive(&'a DirectiveEntry),
}

pub fn introspect(schema: &Schema, field: &MetaField, size: &mut AnswerSize) -> Result<Answer, ReadStop> {
	let item = match (field.name.as_str(), &field.type_name) {
		("__schema", _) => Some(Item::Schema),
		("__type", Some(name)) => named(schema, name),
		(name, _) => unreachable!("'{name}' is no introspection"),
	};
	one(schema, item, field, size)
}

fn named<'a>(schema: &'a Schema, name: &str) -> Option<Item<'a>> {
	schema.find(name).map(|id| Item::Named(schema.entry(id)))
}

fn one(schema: &Schema, item: Option<Item<'_>>, field: &MetaField, size: &mut AnswerSize) -> Result<Answer, ReadStop> {
	Ok(match item {
		Some(item) => Answer::One(node(schema, item, field, size)?),
		None => Answer::None,
	})
}

fn many<'a>(
	schema: &Schema,
	items: impl Iterator<Item = Item<'a>>,
	field: &MetaField,
	size: &mut AnswerSize,
) -> Result<Answer, ReadStop> {
	Ok(Answer::Many(items.map(|item| node(schema, item, field, size)).collect::<Result<_, _>>()?))
}

fn node(schema: &Schema, item: Item<'_>, field: &MetaField, size: &mut AnswerSize) -> Result<Node, ReadStop> {
	let mut fields = Vec::with_capacity(field.fields.len());
	for inner in &field.fields {
		let answer = match (inner.name.as_str(), item) {
			("__typename", item) => text(type_name(item)),
			(_, Item::Schema) => schema_field(schema, inner, size)?,
			(_, Item::Named(entry)) => type_field(schema, entry, inner, size)?,
			(_, Item::Part(part)) => part_field(schema, part, inner, size)?,
			(_, Item::Field(entry)) => match inner.name.as_str() {
				"args" => inputs(schema, &entry.arguments, inner, size)?,
				"type" => one(schema, Some(Item::Part(part_of(&entry.ty))), inner, size)?,
				_ => described(&entry.name, &entry.description, &entry.deprecated, inner),
			},
			(_, Item::Input(entry)) => match inner.name.as_str() {
				"type" => one(schema, Some(Item::Part(part_of(&entry.ty))), inner, size)?,
				"defaultValue" => optional(entry.value_by_default.as_ref().map(written).as_deref()),
				_ => described(&entry.name, &entry.description, &entry.deprecated, inner),
			},
			(_, Item::EnumValue(entry)) => {
				described(&entry.name, &entry.description, &entry.deprecated, inner)
			}
			(_, Item::Directive(entry)) => match inner.name.as_str() {
				"args" => inputs(schema, &entry.arguments, inner, size)?,
				"isRepeatable" => Answer::Value(Value::Bool(entry.repeatable)),
				"locations" => {
					let names = entry.locations.iter().map(|location| location_name(*location));
					Answer::Value(Value::list_literal(
						names.map(|name| Value::Utf8(name.to_string())).collect(),
					))
				}
				_ => described(&entry.name, &entry.description, &entry.deprecated, inner),
			},
		};
		fields.push(size.field(&inner.key, answer)?);
	}
	Ok(Node {
		fields,
	})
}

fn type_name(item: Item<'_>) -> &'static str {
	match item {
		Item::Schema => "__Schema",
		Item::Named(_) | Item::Part(_) => "__Type",
		Item::Field(_) => "__Field",
		Item::Input(_) => "__InputValue",
		Item::EnumValue(_) => "__EnumValue",
		Item::Directive(_) => "__Directive",
	}
}

fn schema_field(schema: &Schema, field: &MetaField, size: &mut AnswerSize) -> Result<Answer, ReadStop> {
	let system = schema.system();
	let root = |name: &Option<String>, size: &mut AnswerSize| {
		one(schema, name.as_ref().and_then(|name| self::named(schema, name)), field, size)
	};
	Ok(match field.name.as_str() {
		"description" => optional(system.description.as_deref()),
		"types" => many(schema, system.types.iter().map(Item::Named), field, size)?,
		"queryType" => root(&system.query, size)?,
		"mutationType" => root(&system.mutation, size)?,
		"subscriptionType" => root(&system.subscription, size)?,
		"directives" => {
			let shown = system.directives.iter().filter(|entry| shows(&entry.deprecated, field));
			many(schema, shown.map(Item::Directive), field, size)?
		}
		name => unreachable!("'__Schema' has no field '{name}'"),
	})
}

fn type_field(
	schema: &Schema,
	entry: &TypeEntry,
	field: &MetaField,
	size: &mut AnswerSize,
) -> Result<Answer, ReadStop> {
	Ok(match (field.name.as_str(), &entry.kind) {
		("kind", kind) => text(kind_name(kind)),
		("name", _) => text(&entry.name),
		("description", _) => optional(entry.description.as_deref()),
		(
			"specifiedByURL",
			TypeShape::Scalar(Scalar::Custom {
				specified_by,
			}),
		) => optional(specified_by.as_deref()),
		(
			"fields",
			TypeShape::Object {
				fields,
				..
			}
			| TypeShape::Interface {
				fields,
				..
			},
		) => {
			let shown = fields.iter().filter(|entry| {
				entry.origin != FieldOrigin::Ambiguous && shows(&entry.deprecated, field)
			});
			many(schema, shown.map(Item::Field), field, size)?
		}
		(
			"interfaces",
			TypeShape::Object {
				implements,
				..
			}
			| TypeShape::Interface {
				implements,
				..
			},
		) => many(schema, implements.iter().filter_map(|name| named(schema, name)), field, size)?,
		(
			"possibleTypes",
			TypeShape::Interface {
				..
			}
			| TypeShape::Union {
				..
			},
		) => {
			let id = schema.find(&entry.name).expect("the type is part of the schema");
			let possible = schema.possible_types(id);
			many(schema, possible.iter().map(|id| Item::Named(schema.entry(*id))), field, size)?
		}
		(
			"enumValues",
			TypeShape::Enum {
				values,
			},
		) => {
			let shown = values.iter().filter(|entry| shows(&entry.deprecated, field));
			many(schema, shown.map(Item::EnumValue), field, size)?
		}
		(
			"inputFields",
			TypeShape::InputObject {
				fields,
				..
			},
		) => inputs(schema, fields, field, size)?,
		(
			"isOneOf",
			TypeShape::InputObject {
				one_of,
				..
			},
		) => Answer::Value(Value::Bool(*one_of)),
		_ => Answer::None,
	})
}

fn part_of(ty: &Type) -> TypePart<'_> {
	TypePart {
		ty,
		depth: 0,
		required: false,
	}
}

fn part_field(
	schema: &Schema,
	part: TypePart<'_>,
	field: &MetaField,
	size: &mut AnswerSize,
) -> Result<Answer, ReadStop> {
	let is_list = part.depth < part.ty.lists_nullable.len();
	let nullable = part.ty.lists_nullable.get(part.depth).copied().unwrap_or(part.ty.nullable);
	let (kind, inner) = if !nullable && !part.required {
		let inner = TypePart {
			required: true,
			..part
		};
		("NON_NULL", inner)
	} else if is_list {
		let inner = TypePart {
			depth: part.depth + 1,
			required: false,
			..part
		};
		("LIST", inner)
	} else {
		let id = schema.find(&part.ty.name.0).expect("a field uses only known types");
		return type_field(schema, schema.entry(id), field, size);
	};
	Ok(match field.name.as_str() {
		"kind" => text(kind),
		"ofType" => one(schema, Some(Item::Part(inner)), field, size)?,
		_ => Answer::None,
	})
}

fn inputs(
	schema: &Schema,
	inputs: &[InputEntry],
	field: &MetaField,
	size: &mut AnswerSize,
) -> Result<Answer, ReadStop> {
	many(schema, inputs.iter().filter(|entry| shows(&entry.deprecated, field)).map(Item::Input), field, size)
}

fn shows(deprecated: &Option<String>, field: &MetaField) -> bool {
	deprecated.is_none() || field.include_deprecated
}

fn described(name: &str, description: &Option<String>, deprecated: &Option<String>, field: &MetaField) -> Answer {
	match field.name.as_str() {
		"name" => text(name),
		"description" => optional(description.as_deref()),
		"isDeprecated" => Answer::Value(Value::Bool(deprecated.is_some())),
		"deprecationReason" => optional(deprecated.as_deref()),
		other => unreachable!("'{name}' has no field '{other}'"),
	}
}

fn text(text: &str) -> Answer {
	Answer::Value(Value::Utf8(text.to_string()))
}

fn optional(value: Option<&str>) -> Answer {
	value.map_or(Answer::None, text)
}

fn kind_name(kind: &TypeShape) -> &'static str {
	match kind {
		TypeShape::Scalar(_) => "SCALAR",
		TypeShape::Object {
			..
		} => "OBJECT",
		TypeShape::Interface {
			..
		} => "INTERFACE",
		TypeShape::Union {
			..
		} => "UNION",
		TypeShape::Enum {
			..
		} => "ENUM",
		TypeShape::InputObject {
			..
		} => "INPUT_OBJECT",
	}
}

fn location_name(location: DirectiveLocation) -> &'static str {
	match location {
		DirectiveLocation::Query => "QUERY",
		DirectiveLocation::Mutation => "MUTATION",
		DirectiveLocation::Subscription => "SUBSCRIPTION",
		DirectiveLocation::Field => "FIELD",
		DirectiveLocation::FragmentDefinition => "FRAGMENT_DEFINITION",
		DirectiveLocation::FragmentSpread => "FRAGMENT_SPREAD",
		DirectiveLocation::InlineFragment => "INLINE_FRAGMENT",
		DirectiveLocation::VariableDefinition => "VARIABLE_DEFINITION",
		DirectiveLocation::Schema => "SCHEMA",
		DirectiveLocation::Scalar => "SCALAR",
		DirectiveLocation::Object => "OBJECT",
		DirectiveLocation::FieldDefinition => "FIELD_DEFINITION",
		DirectiveLocation::ArgumentDefinition => "ARGUMENT_DEFINITION",
		DirectiveLocation::Interface => "INTERFACE",
		DirectiveLocation::Union => "UNION",
		DirectiveLocation::Enum => "ENUM",
		DirectiveLocation::EnumValue => "ENUM_VALUE",
		DirectiveLocation::InputObject => "INPUT_OBJECT",
		DirectiveLocation::InputFieldDefinition => "INPUT_FIELD_DEFINITION",
		DirectiveLocation::DirectiveDefinition => "DIRECTIVE_DEFINITION",
	}
}

fn written(value: &InputValue) -> String {
	match value {
		InputValue::Null => "null".to_string(),
		InputValue::Boolean(boolean) => boolean.to_string(),
		InputValue::Number(text) | InputValue::Enum(text) => text.clone(),
		InputValue::String(text) => quoted(text),
		InputValue::List(items) => format!("[{}]", items.iter().map(written).collect::<Vec<_>>().join(", ")),
		InputValue::Object(fields) => {
			let fields = fields.iter().map(|(name, value)| format!("{name}: {}", written(value)));
			format!("{{{}}}", fields.collect::<Vec<_>>().join(", "))
		}
	}
}

fn quoted(text: &str) -> String {
	let mut quoted = String::from("\"");
	for c in text.chars() {
		match c {
			'"' => quoted.push_str("\\\""),
			'\\' => quoted.push_str("\\\\"),
			'\n' => quoted.push_str("\\n"),
			'\r' => quoted.push_str("\\r"),
			'\t' => quoted.push_str("\\t"),
			c if c.is_control() => quoted.push_str(&format!("\\u{:04X}", u32::from(c))),
			c => quoted.push(c),
		}
	}
	quoted.push('"');
	quoted
}
