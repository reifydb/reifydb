// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use crate::{
	document::{
		Definition, Document,
		executable::{FragmentDefinition, OperationType, Selection, SelectionSet},
		position::Positioned,
	},
	schema::{Schema, TypeId},
};

#[derive(Debug)]
pub(crate) struct Scope<'a> {
	pub schema: &'a Schema,
	pub document: &'a Document,
	pub fragments: HashMap<&'a str, &'a Positioned<FragmentDefinition>>,
	pub parents: Vec<Option<TypeId>>,
}

impl<'a> Scope<'a> {
	pub(crate) fn new(schema: &'a Schema, document: &'a Document) -> Self {
		let mut parents = vec![None; document.selections.len()];
		let mut fragments = HashMap::new();
		let system = schema.system();
		let mut waiting: Vec<(&SelectionSet, Option<TypeId>)> = Vec::new();
		for definition in &document.definitions {
			match definition {
				Definition::Operation(operation) => {
					let root = match operation.node.ty {
						OperationType::Query => &system.query,
						OperationType::Mutation => &system.mutation,
						OperationType::Subscription => &system.subscription,
					};
					let root = root.as_ref().and_then(|name| schema.find(name));
					waiting.push((&operation.node.selection_set.node, root));
				}
				Definition::Fragment(fragment) => {
					fragments.insert(fragment.node.name.node.0.as_str(), fragment);
					let ty = composite(schema, &fragment.node.type_condition.node.0);
					waiting.push((&fragment.node.selection_set.node, ty));
				}
				_ => {}
			}
		}
		while let Some((set, parent)) = waiting.pop() {
			for id in &set.items {
				parents[id.0 as usize] = parent;
				match document.selection(*id) {
					Selection::Field(field) => {
						if let Some(inner) = &field.node.selection_set {
							let ty = parent
								.and_then(|parent| {
									schema.field(parent, &field.node.name.node.0)
								})
								.and_then(|entry| composite(schema, &entry.ty.name.0));
							waiting.push((&inner.node, ty));
						}
					}
					Selection::InlineFragment(fragment) => {
						let ty = match &fragment.node.type_condition {
							Some(name) => composite(schema, &name.node.0),
							None => parent,
						};
						waiting.push((&fragment.node.selection_set.node, ty));
					}
					Selection::FragmentSpread(_) => {}
				}
			}
		}
		Self {
			schema,
			document,
			fragments,
			parents,
		}
	}
}

fn composite(schema: &Schema, name: &str) -> Option<TypeId> {
	schema.find(name).filter(|id| schema.entry(*id).is_composite())
}
