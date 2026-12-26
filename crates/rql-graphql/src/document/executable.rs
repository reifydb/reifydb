// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
//
// This file includes and modifies code from the async-graphql project (https://github.com/async-graphql/async-graphql),
// async-graphql-parser 7.2.1, src/types/executable.rs,
// originally licensed under the MIT License or the Apache License, Version 2.0.
// Original authors:
//   sunli, Koxiaet
//
// The original Apache License can be found at:
//   http://www.apache.org/licenses/LICENSE-2.0

use crate::document::{Argument, Directive, SelectionId, Type, ValueId, position::Positioned, value::Name};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OperationType {
	Query,
	Mutation,
	Subscription,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OperationDefinition {
	pub description: Option<Positioned<String>>,
	pub ty: OperationType,
	pub name: Option<Positioned<Name>>,
	pub variable_definitions: Vec<Positioned<VariableDefinition>>,
	pub directives: Vec<Positioned<Directive>>,
	pub selection_set: Positioned<SelectionSet>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VariableDefinition {
	pub description: Option<Positioned<String>>,
	pub name: Positioned<Name>,
	pub ty: Positioned<Type>,
	pub value_by_default: Option<ValueId>,
	pub directives: Vec<Positioned<Directive>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SelectionSet {
	pub items: Vec<SelectionId>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Selection {
	Field(Positioned<Field>),
	FragmentSpread(Positioned<FragmentSpread>),
	InlineFragment(Positioned<InlineFragment>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Field {
	pub alias: Option<Positioned<Name>>,
	pub name: Positioned<Name>,
	pub arguments: Vec<Argument>,
	pub directives: Vec<Positioned<Directive>>,
	pub selection_set: Option<Positioned<SelectionSet>>,
}

impl Field {
	pub fn response_key(&self) -> &Positioned<Name> {
		self.alias.as_ref().unwrap_or(&self.name)
	}
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FragmentSpread {
	pub name: Positioned<Name>,
	pub directives: Vec<Positioned<Directive>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InlineFragment {
	pub type_condition: Option<Positioned<Name>>,
	pub directives: Vec<Positioned<Directive>>,
	pub selection_set: Positioned<SelectionSet>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FragmentDefinition {
	pub description: Option<Positioned<String>>,
	pub name: Positioned<Name>,
	pub type_condition: Positioned<Name>,
	pub directives: Vec<Positioned<Directive>>,
	pub selection_set: Positioned<SelectionSet>,
}
