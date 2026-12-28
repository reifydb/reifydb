// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::{HashMap, HashSet};

use crate::{
	check::{
		directives_of,
		error::{CheckError, Fault},
		fault_at, fault_at_second, repeated,
		scope::Scope,
	},
	document::{
		Definition,
		executable::{Field, OperationDefinition, OperationType, Selection, SelectionSet},
		position::{Pos, Positioned},
	},
	schema::types::FieldOrigin,
};

pub(crate) fn check(scope: &Scope<'_>, errors: &mut Vec<CheckError>) {
	let mut operations = Vec::new();
	for definition in &scope.document.definitions {
		let (syntax, pos) = match definition {
			Definition::Operation(operation) => {
				operations.push(operation);
				continue;
			}
			Definition::Fragment(_) => continue,
			Definition::Schema(schema) => ("schema definition", schema.pos),
			Definition::Type(ty) => ("type definition", ty.pos),
			Definition::Directive(directive) => ("directive definition", directive.pos),
		};
		errors.push(fault_at(
			Fault::NotExecutable {
				syntax,
			},
			pos,
		));
	}

	let system = scope.schema.system();
	for operation in &operations {
		let root = match operation.node.ty {
			OperationType::Query => &system.query,
			OperationType::Mutation => &system.mutation,
			OperationType::Subscription => &system.subscription,
		};
		if root.is_none() {
			errors.push(fault_at(
				Fault::UnsupportedOperation {
					operation: operation.node.ty,
				},
				operation.pos,
			));
		} else if operation.node.ty == OperationType::Subscription {
			let before = errors.len();
			check_subscription(scope, operation, errors);
			if errors.len() == before {
				check_subscribed_objects(scope, operation, errors);
			}
		}
		if operation.node.name.is_none() && operations.len() > 1 {
			errors.push(fault_at(Fault::UnnamedOperation, operation.pos));
		}
	}

	let names = operations.iter().filter_map(|operation| operation.node.name.as_ref()).collect::<Vec<_>>();
	for (name, group) in repeated(&names, |name| name.node.0.as_str()) {
		errors.push(fault_at_second(
			Fault::RepeatedOperation {
				name: name.to_string(),
			},
			group.iter().map(|name| name.pos).collect(),
		));
	}
}

fn check_subscribed_objects(
	scope: &Scope<'_>,
	operation: &Positioned<OperationDefinition>,
	errors: &mut Vec<CheckError>,
) {
	let system = scope.schema.system();
	let Some(root) = system.subscription.as_ref().and_then(|name| scope.schema.find(name)) else {
		return;
	};
	let mut objects = Vec::new();
	let mut conditions = Vec::new();
	let mut waiting = vec![(root, vec![&operation.node.selection_set.node])];
	while let Some((namespace, sets)) = waiting.pop() {
		let level = level_fields(scope, sets, &mut conditions);
		for fields in level {
			let name = fields[0].node.name.node.0.as_str();
			let Some(entry) = scope.schema.field(namespace, name) else {
				return;
			};
			match entry.origin {
				FieldOrigin::None if name.starts_with("__") => {}
				FieldOrigin::Namespace => {
					let Some(inner) = scope.schema.find(&entry.ty.name.0) else {
						return;
					};
					let sets = fields.iter().filter_map(|field| field.node.selection_set.as_ref());
					waiting.push((inner, sets.map(|set| &set.node).collect()));
				}
				FieldOrigin::Changes(_) => objects.push(fields[0].pos),
				_ => return,
			}
		}
	}
	if objects.len() == 1 && conditions.is_empty() {
		return;
	}
	errors.push(CheckError {
		fault: Fault::SeveralSubscribedObjects,
		at: operation.pos,
		positions: match conditions.is_empty() {
			true => objects,
			false => conditions,
		},
	});
}

fn level_fields<'a>(
	scope: &Scope<'a>,
	sets: Vec<&'a SelectionSet>,
	conditions: &mut Vec<Pos>,
) -> Vec<Vec<&'a Positioned<Field>>> {
	let mut by_key: HashMap<&str, usize> = HashMap::new();
	let mut groups: Vec<Vec<&Positioned<Field>>> = Vec::new();
	let mut seen = HashSet::new();
	let mut open = sets.iter().rev().map(|set| set.items.iter()).collect::<Vec<_>>();
	while let Some(items) = open.last_mut() {
		let Some(id) = items.next() else {
			open.pop();
			continue;
		};
		let selection = scope.document.selection(*id);
		conditions.extend(condition_positions(selection));
		match selection {
			Selection::Field(field) => {
				let key = field.node.response_key().node.0.as_str();
				let index = *by_key.entry(key).or_insert(groups.len());
				if index == groups.len() {
					groups.push(Vec::new());
				}
				groups[index].push(field);
			}
			Selection::InlineFragment(fragment) => open.push(fragment.node.selection_set.node.items.iter()),
			Selection::FragmentSpread(spread) => {
				let name = spread.node.name.node.0.as_str();
				if let Some(fragment) = scope.fragments.get(name).filter(|_| seen.insert(name)) {
					open.push(fragment.node.selection_set.node.items.iter());
				}
			}
		}
	}
	groups
}

fn condition_positions(selection: &Selection) -> Vec<Pos> {
	directives_of(selection)
		.iter()
		.filter(|directive| matches!(directive.node.name.node.0.as_str(), "skip" | "include"))
		.map(|directive| directive.pos)
		.collect()
}

fn check_subscription(scope: &Scope<'_>, operation: &Positioned<OperationDefinition>, errors: &mut Vec<CheckError>) {
	let mut by_key: HashMap<&str, usize> = HashMap::new();
	let mut groups: Vec<Vec<Pos>> = Vec::new();
	let mut conditions = Vec::new();
	let mut wrong = Vec::new();
	let mut seen = HashSet::new();
	let mut open = vec![operation.node.selection_set.node.items.iter()];
	while let Some(items) = open.last_mut() {
		let Some(id) = items.next() else {
			open.pop();
			continue;
		};
		let selection = scope.document.selection(*id);
		conditions.extend(condition_positions(selection));
		match selection {
			Selection::Field(field) => {
				let key = field.node.response_key().node.0.as_str();
				let index = *by_key.entry(key).or_insert(groups.len());
				if index == groups.len() {
					groups.push(Vec::new());
				}
				groups[index].push(field.pos);
				if field.node.name.node.0.starts_with("__") {
					wrong.push(field.pos);
				}
			}
			Selection::InlineFragment(fragment) => open.push(fragment.node.selection_set.node.items.iter()),
			Selection::FragmentSpread(spread) => {
				let name = spread.node.name.node.0.as_str();
				if let Some(fragment) = scope.fragments.get(name).filter(|_| seen.insert(name)) {
					open.push(fragment.node.selection_set.node.items.iter());
				}
			}
		}
	}
	if groups.is_empty() {
		wrong.push(operation.node.selection_set.pos);
	}
	wrong.extend(groups.into_iter().skip(1).flatten());
	if !conditions.is_empty() {
		wrong = conditions;
	}
	if !wrong.is_empty() {
		errors.push(CheckError {
			fault: Fault::SeveralSubscriptionFields,
			at: operation.pos,
			positions: wrong,
		});
	}
}
