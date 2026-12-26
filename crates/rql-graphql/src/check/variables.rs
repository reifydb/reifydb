// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::{HashMap, HashSet};

use crate::{
	TypeAt,
	check::{
		Owner, Slot,
		error::{CheckError, Fault},
		fault_at, fault_at_second, repeated,
		scope::Scope,
	},
	document::{
		Definition,
		executable::{OperationDefinition, VariableDefinition},
		position::{Pos, Positioned},
		value::Value,
	},
};

struct Usage<'a> {
	name: &'a str,
	pos: Pos,
	slot: Slot<'a>,
}

pub(crate) fn check(scope: &Scope<'_>, errors: &mut Vec<CheckError>) {
	let mut in_fragments: HashMap<&str, Vec<Usage<'_>>> = HashMap::new();
	for definition in &scope.document.definitions {
		if let (Definition::Fragment(fragment), Some(owner)) = (definition, Owner::new(definition)) {
			in_fragments.insert(&fragment.node.name.node.0, usages(scope, &owner));
		}
	}
	for definition in &scope.document.definitions {
		let (Definition::Operation(operation), Some(owner)) = (definition, Owner::new(definition)) else {
			continue;
		};
		check_definitions(scope, &operation.node, errors);
		let own = usages(scope, &owner);
		let reached = scope.reached_from(&operation.node.selection_set.node);
		let shared = reached.iter().flat_map(|name| &in_fragments[name]);
		check_usages(scope, operation, own.iter().chain(shared), errors);
	}
}

fn usages<'a>(scope: &Scope<'a>, owner: &Owner<'a>) -> Vec<Usage<'a>> {
	let mut found = Vec::new();
	let mut waiting = scope.slots_in(owner);
	while let Some(slot) = waiting.pop() {
		let value = scope.document.value(slot.value);
		if let Value::Variable(name) = &value.node {
			found.push(Usage {
				name: &name.0,
				pos: value.pos,
				slot,
			});
		}
		waiting.extend(scope.inner_slots(slot));
	}
	found
}

fn check_definitions(scope: &Scope<'_>, operation: &OperationDefinition, errors: &mut Vec<CheckError>) {
	let definitions = &operation.variable_definitions;
	for (name, group) in repeated(definitions, |definition| definition.node.name.node.0.as_str()) {
		errors.push(fault_at_second(
			Fault::RepeatedVariable {
				variable: name.to_string(),
			},
			group.iter().map(|definition| definition.node.name.pos).collect(),
		));
	}
	for definition in definitions {
		let ty = &definition.node.ty;
		let known = scope.schema.find(&ty.node.name.0).map(|id| scope.schema.entry(id).is_input());
		if known != Some(true) {
			let brackets = match known {
				Some(_) => 0,
				None => ty.node.lists_nullable.len(),
			};
			errors.push(fault_at(
				Fault::NotAnInputType {
					variable: definition.node.name.node.0.clone(),
					ty: TypeAt::new(&ty.node).text(),
				},
				Pos {
					line: ty.pos.line,
					column: ty.pos.column + brackets,
				},
			));
		}
	}
}

fn check_usages<'a>(
	scope: &Scope<'a>,
	operation: &'a Positioned<OperationDefinition>,
	usages: impl Iterator<Item = &'a Usage<'a>>,
	errors: &mut Vec<CheckError>,
) {
	let definitions = &operation.node.variable_definitions;
	let by_name = definitions
		.iter()
		.map(|definition| (definition.node.name.node.0.as_str(), definition))
		.collect::<HashMap<_, _>>();
	let mut used = HashSet::new();
	for usage in usages {
		used.insert(usage.name);
		match by_name.get(usage.name) {
			None => errors.push(CheckError {
				fault: Fault::UnknownVariable {
					variable: usage.name.to_string(),
				},
				at: usage.pos,
				positions: vec![usage.pos, operation.pos],
			}),
			Some(definition) => check_type(scope, definition, usage, errors),
		}
	}
	for definition in definitions {
		let name = &definition.node.name.node.0;
		if !used.contains(name.as_str()) {
			errors.push(fault_at(
				Fault::UnusedVariable {
					variable: name.clone(),
				},
				definition.pos,
			));
		}
	}
}

fn check_type(
	scope: &Scope<'_>,
	definition: &Positioned<VariableDefinition>,
	usage: &Usage<'_>,
	errors: &mut Vec<CheckError>,
) {
	let own = TypeAt::new(&definition.node.ty.node);
	let Some(expected) = usage.slot.ty.filter(|_| scope.shape_of(own).is_some()) else {
		return;
	};
	let has_value =
		definition.node.value_by_default.is_some_and(|value| scope.document.value(value).node != Value::Null);
	let may_be_null = usage.slot.has_default || has_value;
	let one_of_null = usage.slot.one_of && own.is_nullable();
	if !fits(own, expected, may_be_null) || one_of_null {
		let mark = if one_of_null && expected.is_nullable() {
			"!"
		} else {
			""
		};
		errors.push(CheckError {
			fault: Fault::WrongVariableType {
				variable: usage.name.to_string(),
				ty: own.text(),
				expected: format!("{}{mark}", expected.text()),
			},
			at: usage.pos,
			positions: vec![definition.pos, usage.pos],
		});
	}
}

fn fits(mut own: TypeAt<'_>, mut expected: TypeAt<'_>, mut may_be_null: bool) -> bool {
	loop {
		if own.is_nullable() && !expected.is_nullable() && !may_be_null {
			return false;
		}
		may_be_null = false;
		match (own.is_list(), expected.is_list()) {
			(true, true) => (own, expected) = (own.item(), expected.item()),
			(false, false) => return own.name() == expected.name(),
			_ => return false,
		}
	}
}
