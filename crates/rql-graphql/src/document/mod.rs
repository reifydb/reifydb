// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
//
// This file includes and modifies code from the async-graphql project (https://github.com/async-graphql/async-graphql),
// async-graphql-parser 7.2.1, src/types/mod.rs,
// originally licensed under the MIT License or the Apache License, Version 2.0.
// Original authors:
//   sunli, Koxiaet
//
// The original Apache License can be found at:
//   http://www.apache.org/licenses/LICENSE-2.0

pub mod executable;
pub mod position;
pub mod service;
pub mod value;

use crate::document::{
	executable::{FragmentDefinition, OperationDefinition, Selection},
	position::Positioned,
	service::{DirectiveDefinition, SchemaDefinition, TypeDefinition},
	value::{Name, Value},
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Document {
	pub definitions: Vec<Definition>,
	pub selections: Vec<Selection>,
	pub values: Vec<Positioned<Value>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SelectionId(pub u32);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ValueId(pub u32);

impl Document {
	pub fn selection(&self, id: SelectionId) -> &Selection {
		&self.selections[id.0 as usize]
	}

	pub fn value(&self, id: ValueId) -> &Positioned<Value> {
		&self.values[id.0 as usize]
	}
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Definition {
	Operation(Positioned<OperationDefinition>),
	Fragment(Positioned<FragmentDefinition>),
	Schema(Positioned<SchemaDefinition>),
	Type(Positioned<TypeDefinition>),
	Directive(Positioned<DirectiveDefinition>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Type {
	pub name: Name,
	pub nullable: bool,
	pub lists_nullable: Vec<bool>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Directive {
	pub name: Positioned<Name>,
	pub arguments: Vec<Argument>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Argument {
	pub name: Positioned<Name>,
	pub value: ValueId,
}
