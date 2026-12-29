// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::layout::RowLayout;
use reifydb_model::internal_error;
use reifydb_value::{
	error::{RuntimeErrorKind, TypeError, ValueError},
	fragment::Fragment,
	value::{
		Value,
		constraint::TypeConstraint,
		value_type::{ValueType, field::FieldType, type_spec::TypeSpec},
	},
};

use crate::{
	expression::branch::BranchLayout,
	stack::infer::{NamedType, OPERATOR, State, Typed},
};

pub(crate) fn untyped() -> NamedType {
	NamedType {
		name: "value".to_string(),
		field_type: FieldType::none_only(),
		untyped: true,
	}
}

pub(crate) fn spec_field(name: &str, type_spec: TypeSpec) -> NamedType {
	NamedType {
		name: name.to_string(),
		field_type: FieldType {
			optional: type_spec.optional,
			..FieldType::from(type_spec.value_type)
		},
		untyped: false,
	}
}

pub(crate) fn constraint_field(name: &str, constraint: &TypeConstraint) -> NamedType {
	spec_field(
		name,
		TypeSpec {
			value_type: constraint.get_type(),
			optional: constraint.is_optional(),
		},
	)
}

pub(crate) fn typed_field(name: &str, value_type: ValueType) -> NamedType {
	NamedType {
		name: name.to_string(),
		field_type: FieldType::from(value_type),
		untyped: false,
	}
}

pub(crate) fn renamed(field: &NamedType, name: &str) -> NamedType {
	NamedType {
		name: name.to_string(),
		field_type: field.field_type.clone(),
		untyped: field.untyped,
	}
}

pub(crate) fn named(typed: Typed, name: &str) -> Typed {
	match typed {
		Typed::Column(field) => Typed::Column(renamed(&field, name)),
		other => other,
	}
}

pub(crate) fn constant(value: &Value) -> Result<Typed, ValueError> {
	let type_spec = match value {
		Value::None {
			inner: ValueType::Any,
		} => return Ok(Typed::Column(untyped())),
		Value::None {
			inner,
		} => TypeSpec::optional(inner.clone()),
		Value::Any(inner) if inner.is_none() => TypeSpec::optional(ValueType::Any),
		Value::Type(_) | Value::Any(_) => TypeSpec::bare(ValueType::Any),
		other => TypeSpec::bare(other.get_type()),
	};
	Ok(Typed::Column(spec_field("value", type_spec)))
}

pub(crate) fn layout_columns(layout: &RowLayout) -> Vec<NamedType> {
	layout.columns()
		.iter()
		.map(|column| NamedType {
			name: column.name.clone(),
			field_type: column.field_type.clone(),
			untyped: false,
		})
		.collect()
}

fn is_system(field: &NamedType) -> bool {
	field.name.starts_with('#')
}

pub(crate) fn first_user(schema: &[NamedType]) -> Result<NamedType, ValueError> {
	schema.iter()
		.find(|field| !is_system(field))
		.cloned()
		.ok_or_else(|| internal_error!("{}: a value with no user column", OPERATOR))
}

pub(crate) fn column_of(typed: &Typed) -> Result<NamedType, ValueError> {
	match typed {
		Typed::Column(field) => Ok(field.clone()),
		Typed::ResultSet(schema) => first_user(schema),
		Typed::Closure {
			..
		} => Err(TypeError::Runtime {
			kind: RuntimeErrorKind::VariableIsClosure {
				fragment: Fragment::None,
			},
			message: "a closure cannot be used as a value".to_string(),
		}
		.into()),
		Typed::Iterator(_) => Err(internal_error!("{}: a FOR iterator cannot be used as a value", OPERATOR)),
	}
}

pub(crate) fn is_record_list(field: &NamedType) -> Result<bool, ValueError> {
	Ok(matches!(
		&field.field_type.value_type,
		ValueType::List(element) if matches!(element.value_type, ValueType::Record(_))
	))
}

pub(crate) fn value_type_of(typed: &Typed) -> Result<ValueType, ValueError> {
	let field = column_of(typed)?;
	Ok(field.field_type.value_type)
}

pub(crate) fn field_of(typed: &Typed, variable: &str, name: &str) -> Result<NamedType, ValueError> {
	let found = match typed {
		Typed::ResultSet(schema) => {
			schema.iter().find(|field| !is_system(field) && field.name == name).cloned()
		}
		Typed::Column(field) if field.name == name => Some(field.clone()),
		Typed::Column(field) => match &field.field_type.value_type {
			ValueType::Record(fields) => fields
				.iter()
				.find(|(key, _)| key == name)
				.map(|(_, type_spec)| spec_field(name, type_spec.clone())),
			_ => None,
		},
		_ => None,
	};
	found.ok_or_else(|| internal_error!("{}: field {} of {} cannot be typed at compile", OPERATOR, name, variable))
}

pub(crate) fn element_of(typed: &Typed) -> Result<Typed, ValueError> {
	match typed {
		Typed::Column(field) => match &field.field_type.value_type {
			ValueType::List(element) => {
				Ok(Typed::Column(spec_field(&field.name, TypeSpec::clone(element))))
			}
			_ => Ok(Typed::Column(field.clone())),
		},
		Typed::ResultSet(schema) => {
			let user: Vec<&NamedType> = schema.iter().filter(|field| !is_system(field)).collect();
			match user.as_slice() {
				[field] => Ok(Typed::Column((*field).clone())),
				_ => Ok(Typed::ResultSet(schema.clone())),
			}
		}
		Typed::Iterator(element) => Ok(element.as_ref().clone()),
		Typed::Closure {
			..
		} => Err(internal_error!("{}: FOR expects columns, got a closure", OPERATOR)),
	}
}

pub(crate) fn end_of(state: &State) -> Result<NamedType, ValueError> {
	match state.emitted.as_ref().or(state.stack.last()) {
		Some(typed) => column_of(typed),
		None => Ok(untyped()),
	}
}

pub(crate) fn across_loop_passes(ends: Vec<(usize, usize, NamedType)>) -> Result<Vec<NamedType>, ValueError> {
	let mut exits: Vec<usize> = Vec::new();
	for (pc, _, _) in &ends {
		if !exits.contains(pc) {
			exits.push(*pc);
		}
	}
	let mut results = Vec::new();
	for exit in exits {
		let group: Vec<&(usize, usize, NamedType)> = ends.iter().filter(|(pc, _, _)| *pc == exit).collect();
		let fields: Vec<NamedType> = group.iter().map(|(_, _, field)| field.clone()).collect();
		let mut passes: Vec<usize> = group.iter().map(|(_, passes, _)| *passes).collect();
		passes.sort_unstable();
		passes.dedup();
		let arms_agree = passes.iter().all(|count| {
			let mut types = group
				.iter()
				.filter(|(_, passes, _)| passes == count)
				.map(|(_, _, field)| (!field.untyped).then(|| field.field_type.value_type.clone()));
			types.next().is_none_or(|first| types.all(|other| other == first))
		});
		match passes.len() > 1 && arms_agree {
			true => match widened(&fields)? {
				Some(field) => results.push(field),
				None => results.extend(fields),
			},
			false => results.extend(fields),
		}
	}
	Ok(results)
}

fn widened(results: &[NamedType]) -> Result<Option<NamedType>, ValueError> {
	let mut wider: Option<TypeSpec> = None;
	let mut skipped = false;
	for field in results {
		if field.untyped {
			skipped = true;
			continue;
		}
		let type_spec = TypeSpec {
			value_type: field.field_type.value_type.clone(),
			optional: field.field_type.optional,
		};
		wider = match wider {
			None => Some(type_spec),
			Some(current) => match widen_integers(&current, &type_spec) {
				Some(next) => Some(next),
				None => return Ok(None),
			},
		};
	}
	Ok(wider.map(|type_spec| {
		spec_field(
			"value",
			TypeSpec {
				optional: type_spec.optional || skipped,
				..type_spec
			},
		)
	}))
}

fn widen_integers(left: &TypeSpec, right: &TypeSpec) -> Option<TypeSpec> {
	let optional = left.optional || right.optional;
	let (left, right) = (&left.value_type, &right.value_type);
	let wider = match (integer_width(left), integer_width(right)) {
		_ if left == right => left.clone(),
		(Some((left_signed, left_width)), Some((right_signed, right_width))) if left_signed == right_signed => {
			match left_width >= right_width {
				true => left.clone(),
				false => right.clone(),
			}
		}
		_ => return None,
	};
	Some(TypeSpec {
		value_type: wider,
		optional,
	})
}

fn integer_width(value_type: &ValueType) -> Option<(bool, u8)> {
	match value_type {
		ValueType::Int8 => Some((true, 1)),
		ValueType::Int16 => Some((true, 2)),
		ValueType::Int32 => Some((true, 4)),
		ValueType::Int64 => Some((true, 8)),
		ValueType::Int128 => Some((true, 16)),
		ValueType::Uint8 => Some((false, 1)),
		ValueType::Uint16 => Some((false, 2)),
		ValueType::Uint32 => Some((false, 4)),
		ValueType::Uint64 => Some((false, 8)),
		ValueType::Uint128 => Some((false, 16)),
		_ => None,
	}
}

pub(crate) fn join(results: Vec<NamedType>, fragment: &Fragment) -> Result<NamedType, ValueError> {
	let mut layout: Option<BranchLayout> = None;
	let mut typed: Option<NamedType> = None;
	let mut optional = false;
	for field in &results {
		let fits_any = field.untyped;
		optional |= match fits_any {
			true => true,
			false => field.field_type.optional,
		};
		let value_type = field.field_type.value_type.clone();
		if !fits_any && typed.is_none() {
			typed = Some(field.clone());
		}
		let column = [(fragment.text(), value_type, fits_any)];
		match layout.as_mut() {
			Some(layout) => layout.admit(column, fragment)?,
			None => layout = Some(BranchLayout::new(column)),
		}
	}
	match (typed, layout) {
		(Some(_), Some(layout)) => match layout.types().first() {
			Some(value_type) if optional => Ok(spec_field("value", TypeSpec::optional(value_type.clone()))),
			Some(value_type) => Ok(typed_field("value", value_type.clone())),
			None => Err(internal_error!("{}: the joined result has no column", OPERATOR)),
		},
		_ => Ok(untyped()),
	}
}
