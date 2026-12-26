// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::{
	check::{
		directive_lists,
		error::{CheckError, Fault},
		fault_at, fault_at_second, is_required, repeated,
		scope::Scope,
	},
	document::{
		Argument,
		executable::{Field, Selection},
		position::{Pos, Positioned},
	},
	schema::types::{FieldEntry, FieldOrigin, InputEntry},
};

pub(crate) fn check(scope: &Scope<'_>, errors: &mut Vec<CheckError>) {
	for (selection, parent) in scope.document.selections.iter().zip(&scope.parents) {
		let Selection::Field(field) = selection else {
			continue;
		};
		check_repeated(&field.node.arguments, errors);
		let Some(parent) = parent else {
			continue;
		};
		let name = &field.node.name.node.0;
		match scope.schema.field(*parent, name) {
			None => errors.push(fault_at(
				Fault::UnknownField {
					field: name.clone(),
				},
				field.pos,
			)),
			Some(entry) if entry.origin == FieldOrigin::Ambiguous => errors.push(fault_at(
				Fault::AmbiguousField {
					field: name.clone(),
				},
				field.pos,
			)),
			Some(entry) => {
				check_selection(scope, field, entry, errors);
				check_arguments(field.pos, &field.node.arguments, &entry.arguments, errors);
			}
		}
	}
	for directive in directive_lists(scope.document).into_iter().flat_map(|(_, list)| list) {
		check_repeated(&directive.node.arguments, errors);
		if let Some(entry) = scope.schema.directive(&directive.node.name.node.0) {
			check_arguments(directive.pos, &directive.node.arguments, &entry.arguments, errors);
		}
	}
}

fn check_selection(scope: &Scope<'_>, field: &Positioned<Field>, entry: &FieldEntry, errors: &mut Vec<CheckError>) {
	let Some(ty) = scope.schema.find(&entry.ty.name.0) else {
		return;
	};
	let name = field.node.name.node.0.clone();
	match (scope.schema.entry(ty).is_composite(), &field.node.selection_set) {
		(true, None) => errors.push(fault_at(
			Fault::MissingSelection {
				field: name,
			},
			field.pos,
		)),
		(false, Some(set)) => errors.push(fault_at(
			Fault::NeedlessSelection {
				field: name,
			},
			set.pos,
		)),
		_ => {}
	}
}

fn check_arguments(pos: Pos, arguments: &[Argument], definitions: &[InputEntry], errors: &mut Vec<CheckError>) {
	for argument in arguments {
		if definitions.iter().all(|known| known.name != argument.name.node.0) {
			errors.push(fault_at(
				Fault::UnknownArgument {
					argument: argument.name.node.0.clone(),
				},
				argument.name.pos,
			));
		}
	}
	for definition in definitions {
		let given = arguments.iter().find(|argument| argument.name.node.0 == definition.name);
		if is_required(definition) && given.is_none() {
			errors.push(fault_at(
				Fault::MissingArgument {
					argument: definition.name.clone(),
				},
				pos,
			));
		}
	}
}

fn check_repeated(arguments: &[Argument], errors: &mut Vec<CheckError>) {
	for (name, group) in repeated(arguments, |argument| argument.name.node.0.as_str()) {
		errors.push(fault_at_second(
			Fault::RepeatedArgument {
				argument: name.to_string(),
			},
			group.iter().map(|argument| argument.name.pos).collect(),
		));
	}
}
