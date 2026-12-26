// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
//
// This file includes and modifies code from the async-graphql project (https://github.com/async-graphql/async-graphql),
// async-graphql-parser 7.2.1, src/types/service.rs,
// originally licensed under the MIT License or the Apache License, Version 2.0.
// Original authors:
//   sunli, Koxiaet
//
// The original Apache License can be found at:
//   http://www.apache.org/licenses/LICENSE-2.0

use crate::document::{Directive, Type, ValueId, executable::OperationType, position::Positioned, value::Name};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchemaDefinition {
	pub extend: bool,
	pub description: Option<Positioned<String>>,
	pub directives: Vec<Positioned<Directive>>,
	pub roots: Vec<(Positioned<OperationType>, Positioned<Name>)>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TypeDefinition {
	pub extend: bool,
	pub description: Option<Positioned<String>>,
	pub name: Positioned<Name>,
	pub directives: Vec<Positioned<Directive>>,
	pub kind: TypeKind,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TypeKind {
	Scalar,
	Object {
		implements: Vec<Positioned<Name>>,
		fields: Vec<Positioned<FieldDefinition>>,
	},
	Interface {
		implements: Vec<Positioned<Name>>,
		fields: Vec<Positioned<FieldDefinition>>,
	},
	Union {
		members: Vec<Positioned<Name>>,
	},
	Enum {
		values: Vec<Positioned<EnumValueDefinition>>,
	},
	InputObject {
		fields: Vec<Positioned<InputValueDefinition>>,
	},
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FieldDefinition {
	pub description: Option<Positioned<String>>,
	pub name: Positioned<Name>,
	pub arguments: Vec<Positioned<InputValueDefinition>>,
	pub ty: Positioned<Type>,
	pub directives: Vec<Positioned<Directive>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnumValueDefinition {
	pub description: Option<Positioned<String>>,
	pub value: Positioned<Name>,
	pub directives: Vec<Positioned<Directive>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InputValueDefinition {
	pub description: Option<Positioned<String>>,
	pub name: Positioned<Name>,
	pub ty: Positioned<Type>,
	pub value_by_default: Option<ValueId>,
	pub directives: Vec<Positioned<Directive>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirectiveDefinition {
	pub extend: bool,
	pub description: Option<Positioned<String>>,
	pub name: Positioned<Name>,
	pub arguments: Vec<Positioned<InputValueDefinition>>,
	pub directives: Vec<Positioned<Directive>>,
	pub repeatable: bool,
	pub locations: Vec<Positioned<DirectiveLocation>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DirectiveLocation {
	Query,
	Mutation,
	Subscription,
	Field,
	FragmentDefinition,
	FragmentSpread,
	InlineFragment,
	VariableDefinition,
	Schema,
	Scalar,
	Object,
	FieldDefinition,
	ArgumentDefinition,
	Interface,
	Union,
	Enum,
	EnumValue,
	InputObject,
	InputFieldDefinition,
	DirectiveDefinition,
}
