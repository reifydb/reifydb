// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::LazyLock;

use crate::{
	document::{Type, service::DirectiveLocation, value::Name},
	schema::types::{
		DirectiveEntry, EnumEntry, EnumOrigin, FieldEntry, FieldOrigin, InputEntry, Scalar, TypeEntry,
		TypeShape,
	},
	values::{InputValue, scalar::COLUMN_TYPES},
};

const STANDARD_SCALARS: [(&str, Scalar); 5] = [
	("Int", Scalar::Int),
	("Float", Scalar::Float),
	("String", Scalar::String),
	("Boolean", Scalar::Boolean),
	("ID", Scalar::Id),
];

pub(crate) fn own_scalars() -> impl Iterator<Item = (String, Scalar)> {
	STANDARD_SCALARS
		.into_iter()
		.map(|(name, scalar)| (name.to_string(), scalar))
		.chain(COLUMN_TYPES.into_iter().map(|ty| (ty.to_string(), Scalar::Column(ty))))
}

pub(crate) struct OwnFields {
	pub typename: FieldEntry,
	pub schema: FieldEntry,
	pub ty: FieldEntry,
}

pub(crate) fn own_fields() -> &'static OwnFields {
	static FIELDS: LazyLock<OwnFields> = LazyLock::new(|| OwnFields {
		typename: field("__typename", "String!"),
		schema: field("__schema", "__Schema!"),
		ty: FieldEntry {
			arguments: vec![input("name", "String!", None)],
			..field("__type", "__Type")
		},
	});
	&FIELDS
}

pub(crate) fn own_types() -> Vec<TypeEntry> {
	let scalars = own_scalars().map(|(name, scalar)| entry(&name, TypeShape::Scalar(scalar)));
	let introspection = [
		object(
			"__Schema",
			vec![
				field("description", "String"),
				field("types", "[__Type!]!"),
				field("queryType", "__Type!"),
				field("mutationType", "__Type"),
				field("subscriptionType", "__Type"),
				with_deprecated("directives", "[__Directive!]!"),
			],
		),
		object(
			"__Type",
			vec![
				field("kind", "__TypeKind!"),
				field("name", "String"),
				field("description", "String"),
				field("specifiedByURL", "String"),
				with_deprecated("fields", "[__Field!]"),
				field("interfaces", "[__Type!]"),
				field("possibleTypes", "[__Type!]"),
				with_deprecated("enumValues", "[__EnumValue!]"),
				with_deprecated("inputFields", "[__InputValue!]"),
				field("ofType", "__Type"),
				field("isOneOf", "Boolean"),
			],
		),
		object(
			"__Field",
			vec![
				field("name", "String!"),
				field("description", "String"),
				with_deprecated("args", "[__InputValue!]!"),
				field("type", "__Type!"),
				field("isDeprecated", "Boolean!"),
				field("deprecationReason", "String"),
			],
		),
		object(
			"__InputValue",
			vec![
				field("name", "String!"),
				field("description", "String"),
				field("type", "__Type!"),
				field("defaultValue", "String"),
				field("isDeprecated", "Boolean!"),
				field("deprecationReason", "String"),
			],
		),
		object(
			"__EnumValue",
			vec![
				field("name", "String!"),
				field("description", "String"),
				field("isDeprecated", "Boolean!"),
				field("deprecationReason", "String"),
			],
		),
		object(
			"__Directive",
			vec![
				field("name", "String!"),
				field("description", "String"),
				field("isRepeatable", "Boolean!"),
				field("locations", "[__DirectiveLocation!]!"),
				with_deprecated("args", "[__InputValue!]!"),
				field("isDeprecated", "Boolean!"),
				field("deprecationReason", "String"),
			],
		),
		values(
			"__TypeKind",
			&["SCALAR", "OBJECT", "INTERFACE", "UNION", "ENUM", "INPUT_OBJECT", "LIST", "NON_NULL"],
		),
		values(
			"__DirectiveLocation",
			&[
				"QUERY",
				"MUTATION",
				"SUBSCRIPTION",
				"FIELD",
				"FRAGMENT_DEFINITION",
				"FRAGMENT_SPREAD",
				"INLINE_FRAGMENT",
				"VARIABLE_DEFINITION",
				"SCHEMA",
				"SCALAR",
				"OBJECT",
				"FIELD_DEFINITION",
				"ARGUMENT_DEFINITION",
				"INTERFACE",
				"UNION",
				"ENUM",
				"ENUM_VALUE",
				"INPUT_OBJECT",
				"INPUT_FIELD_DEFINITION",
				"DIRECTIVE_DEFINITION",
			],
		),
	];
	scalars.chain(introspection).collect()
}

pub(crate) fn own_directives() -> Vec<DirectiveEntry> {
	let selection =
		vec![DirectiveLocation::Field, DirectiveLocation::FragmentSpread, DirectiveLocation::InlineFragment];
	let reason = InputValue::String("No longer supported".to_string());
	vec![
		directive("skip", vec![input("if", "Boolean!", None)], selection.clone()),
		directive("include", vec![input("if", "Boolean!", None)], selection),
		directive(
			"deprecated",
			vec![input("reason", "String!", Some(reason))],
			vec![
				DirectiveLocation::FieldDefinition,
				DirectiveLocation::ArgumentDefinition,
				DirectiveLocation::InputFieldDefinition,
				DirectiveLocation::EnumValue,
				DirectiveLocation::DirectiveDefinition,
			],
		),
		directive("specifiedBy", vec![input("url", "String!", None)], vec![DirectiveLocation::Scalar]),
		directive("oneOf", Vec::new(), vec![DirectiveLocation::InputObject]),
	]
}

pub(crate) fn type_of(text: &str) -> Type {
	let mut rest = text;
	let mut lists_nullable = Vec::new();
	loop {
		let nullable = !rest.ends_with('!');
		rest = rest.trim_end_matches('!');
		match rest.strip_prefix('[').and_then(|inner| inner.strip_suffix(']')) {
			Some(inner) => {
				lists_nullable.push(nullable);
				rest = inner;
			}
			None => {
				return Type {
					name: Name(rest.to_string()),
					nullable,
					lists_nullable,
				};
			}
		}
	}
}

fn entry(name: &str, kind: TypeShape) -> TypeEntry {
	TypeEntry {
		name: name.to_string(),
		description: None,
		kind,
	}
}

fn object(name: &str, fields: Vec<FieldEntry>) -> TypeEntry {
	entry(
		name,
		TypeShape::Object {
			implements: Vec::new(),
			fields,
		},
	)
}

fn values(name: &str, values: &[&str]) -> TypeEntry {
	let values = values
		.iter()
		.map(|value| EnumEntry {
			name: value.to_string(),
			description: None,
			deprecated: None,
			origin: EnumOrigin::None,
		})
		.collect();
	entry(
		name,
		TypeShape::Enum {
			values,
		},
	)
}

fn field(name: &str, ty: &str) -> FieldEntry {
	FieldEntry {
		name: name.to_string(),
		description: None,
		arguments: Vec::new(),
		ty: type_of(ty),
		deprecated: None,
		origin: FieldOrigin::None,
	}
}

fn with_deprecated(name: &str, ty: &str) -> FieldEntry {
	FieldEntry {
		arguments: vec![input("includeDeprecated", "Boolean!", Some(InputValue::Boolean(false)))],
		..field(name, ty)
	}
}

fn input(name: &str, ty: &str, value_by_default: Option<InputValue>) -> InputEntry {
	InputEntry {
		name: name.to_string(),
		description: None,
		ty: type_of(ty),
		value_by_default,
		deprecated: None,
		filter: None,
	}
}

fn directive(name: &str, arguments: Vec<InputEntry>, locations: Vec<DirectiveLocation>) -> DirectiveEntry {
	DirectiveEntry {
		name: name.to_string(),
		description: None,
		arguments,
		repeatable: false,
		locations,
		deprecated: None,
	}
}
