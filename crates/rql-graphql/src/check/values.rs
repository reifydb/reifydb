// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::{
	TypeAt,
	check::{
		Owner, Slot,
		error::{CheckError, Fault},
		fault_at, fault_at_second, is_required, repeated,
		scope::Scope,
	},
	document::{
		Definition, ValueId,
		position::Positioned,
		value::{Name, Value},
	},
	schema::types::{InputEntry, TypeShape},
	values::scalar::accepts_literal,
};

pub(crate) fn check(scope: &Scope<'_>, errors: &mut Vec<CheckError>) {
	for value in &scope.document.values {
		if let Value::Object(entries) = &value.node {
			for (name, group) in repeated(entries, |(name, _)| name.node.0.as_str()) {
				errors.push(fault_at_second(
					Fault::RepeatedInputField {
						field: name.to_string(),
					},
					group.iter().map(|(name, _)| name.pos).collect(),
				));
			}
		}
	}

	let mut waiting = Vec::new();
	for definition in &scope.document.definitions {
		waiting.extend(Owner::new(definition).into_iter().flat_map(|owner| scope.slots_in(&owner)));
		if let Definition::Operation(operation) = definition {
			for variable in &operation.node.variable_definitions {
				waiting.extend(scope.directive_slots(&variable.node.directives));
				waiting.extend(variable.node.value_by_default.map(|value| Slot {
					ty: Some(TypeAt::new(&variable.node.ty.node)),
					has_default: false,
					one_of: false,
					value,
				}));
			}
		}
	}
	while let Some(slot) = waiting.pop() {
		let Some(at) = slot.ty else {
			continue;
		};
		if check_value(scope, at, slot.value, errors) {
			waiting.extend(scope.inner_slots(slot));
		}
	}
}

fn check_value(scope: &Scope<'_>, at: TypeAt<'_>, value: ValueId, errors: &mut Vec<CheckError>) -> bool {
	let Some(shape) = scope.shape_of(at) else {
		return false;
	};
	let value = scope.document.value(value);
	let accepted = match (&value.node, shape) {
		(Value::Variable(_), _) => true,
		(Value::Null, _) => at.is_nullable(),
		(Value::List(_), _) if at.is_list() => return true,
		(
			Value::Object(entries),
			TypeShape::InputObject {
				one_of,
				fields,
			},
		) => {
			check_entries(entries, fields, value, errors);
			let known = |name: &str| fields.iter().any(|field| field.name == name);
			let all_known = entries.iter().all(|(name, _)| known(&name.node.0));
			if *one_of && all_known && entries.len() != 1 {
				errors.push(fault_at(
					Fault::WrongValue {
						expected: format!("exactly one field of '{}'", at.name()),
					},
					value.pos,
				));
			}
			if *one_of
				&& let [(_, only)] = entries.as_slice()
				&& scope.document.value(*only).node == Value::Null
			{
				errors.push(fault_at(
					Fault::WrongValue {
						expected: format!("a field of '{}' with a value", at.name()),
					},
					value.pos,
				));
			}
			return true;
		}
		(node, TypeShape::Scalar(scalar)) => accepts_literal(scalar, node),
		(
			Value::Enum(name),
			TypeShape::Enum {
				values,
			},
		) => values.iter().any(|value| value.name == name.0),
		_ => false,
	};
	if !accepted {
		errors.push(fault_at(
			Fault::WrongValue {
				expected: at.text(),
			},
			value.pos,
		));
	}
	false
}

fn check_entries(
	entries: &[(Positioned<Name>, ValueId)],
	fields: &[InputEntry],
	value: &Positioned<Value>,
	errors: &mut Vec<CheckError>,
) {
	for (name, _) in entries {
		if fields.iter().all(|field| field.name != name.node.0) {
			errors.push(fault_at(
				Fault::UnknownInputField {
					field: name.node.0.clone(),
				},
				name.pos,
			));
		}
	}
	for field in fields.iter().filter(|field| is_required(field)) {
		if entries.iter().all(|(name, _)| name.node.0 != field.name) {
			errors.push(fault_at(
				Fault::MissingInputField {
					field: field.name.clone(),
				},
				value.pos,
			));
		}
	}
}
