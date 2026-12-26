// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::{HashMap, HashSet};

use crate::{
	check::{
		error::{CheckError, Fault},
		fault_at, fault_at_second, repeated,
		scope::Scope,
	},
	document::{
		Definition,
		executable::{FragmentSpread, Selection},
		position::{Pos, Positioned},
		value::Name,
	},
	schema::TypeId,
};

pub(crate) fn check(scope: &Scope<'_>, errors: &mut Vec<CheckError>) {
	let mut used = HashSet::new();
	let mut fragments = Vec::new();
	for definition in &scope.document.definitions {
		match definition {
			Definition::Operation(operation) => {
				used.extend(scope.reached_from(&operation.node.selection_set.node))
			}
			Definition::Fragment(fragment) => fragments.push(fragment),
			_ => {}
		}
	}
	for fragment in &fragments {
		let name = &fragment.node.name.node.0;
		check_type(scope, &fragment.node.type_condition, errors);
		if !used.contains(name.as_str()) {
			errors.push(fault_at(
				Fault::UnusedFragment {
					fragment: name.clone(),
				},
				fragment.pos,
			));
		}
	}
	for (name, group) in repeated(&fragments, |fragment| fragment.node.name.node.0.as_str()) {
		errors.push(fault_at_second(
			Fault::RepeatedFragment {
				fragment: name.to_string(),
			},
			group.iter().map(|fragment| fragment.node.name.pos).collect(),
		));
	}
	for (selection, parent) in scope.document.selections.iter().zip(&scope.parents) {
		match selection {
			Selection::Field(_) => {}
			Selection::InlineFragment(fragment) => {
				if let Some(name) = &fragment.node.type_condition {
					check_type(scope, name, errors);
					check_possible(scope, *parent, name, fragment.pos, errors);
				}
			}
			Selection::FragmentSpread(spread) => {
				let name = &spread.node.name;
				match scope.fragments.get(name.node.0.as_str()) {
					Some(fragment) => check_possible(
						scope,
						*parent,
						&fragment.node.type_condition,
						spread.pos,
						errors,
					),
					None => errors.push(fault_at(
						Fault::UnknownFragment {
							fragment: name.node.0.clone(),
						},
						name.pos,
					)),
				}
			}
		}
	}
	check_cycles(scope, errors);
}

fn check_type(scope: &Scope<'_>, name: &Positioned<Name>, errors: &mut Vec<CheckError>) {
	let fault = match scope.schema.find(&name.node.0) {
		None => Fault::UnknownType {
			name: name.node.0.clone(),
		},
		Some(ty) if !scope.schema.entry(ty).is_composite() => Fault::FragmentOnLeaf {
			name: name.node.0.clone(),
		},
		Some(_) => return,
	};
	errors.push(fault_at(fault, name.pos));
}

fn check_possible(
	scope: &Scope<'_>,
	parent: Option<TypeId>,
	on: &Positioned<Name>,
	pos: Pos,
	errors: &mut Vec<CheckError>,
) {
	let schema = scope.schema;
	let (Some(parent), Some(own)) = (parent, schema.find(&on.node.0)) else {
		return;
	};
	if own == parent || !schema.entry(own).is_composite() {
		return;
	}
	let possible = schema.possible_types(parent);
	if !schema.possible_types(own).iter().any(|ty| possible.contains(ty)) {
		errors.push(fault_at(
			Fault::ImpossibleFragment {
				on: on.node.0.clone(),
				parent: schema.entry(parent).name.clone(),
			},
			pos,
		));
	}
}

fn check_cycles(scope: &Scope<'_>, errors: &mut Vec<CheckError>) {
	let mut seen = HashSet::new();
	for definition in &scope.document.definitions {
		let Definition::Fragment(fragment) = definition else {
			continue;
		};
		let name = fragment.node.name.node.0.as_str();
		if !seen.insert(name) {
			continue;
		}
		let mut depths = HashMap::from([(name, 0)]);
		let mut path: Vec<&Positioned<FragmentSpread>> = Vec::new();
		let mut open = vec![(name, scope.spreads_in(&fragment.node.selection_set.node).into_iter())];
		while let Some((name, spreads)) = open.last_mut() {
			let Some(spread) = spreads.next() else {
				depths.remove(name);
				open.pop();
				path.pop();
				continue;
			};
			let next = spread.node.name.node.0.as_str();
			if let Some(depth) = depths.get(next) {
				let cycle = path[*depth..].iter().copied().chain([spread]);
				errors.push(CheckError {
					fault: Fault::FragmentCycle {
						fragment: next.to_string(),
					},
					at: spread.pos,
					positions: cycle.map(|spread| spread.pos).collect(),
				});
			} else if let Some(fragment) = scope.fragments.get(next).filter(|_| seen.insert(next)) {
				path.push(spread);
				depths.insert(next, path.len());
				let spreads = scope.spreads_in(&fragment.node.selection_set.node);
				open.push((next, spreads.into_iter()));
			}
		}
	}
}
