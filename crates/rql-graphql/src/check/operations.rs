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
		executable::{OperationDefinition, OperationType, Selection},
		position::{Pos, Positioned},
	},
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
			check_subscription(scope, operation, errors);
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
		conditions.extend(directives_of(selection)
			.iter()
			.filter(|directive| matches!(directive.node.name.node.0.as_str(), "skip" | "include"))
			.map(|directive| directive.pos));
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
