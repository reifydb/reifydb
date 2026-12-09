// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{
	layout::{LayoutColumn, RowLayout},
	view::Row,
};
use reifydb_core::{
	expression::reference::VariableExpression,
	value::cast::error::CastError,
};
use reifydb_value::{
	error::{BinaryOp, RuntimeErrorKind, TypeError, ValueError},
	fragment::Fragment,
	value::{
		Value,
		constraint::{Constraint, TypeConstraint},
		value_type::{
			ValueType,
			field::{FieldType, is_sumtype_tag_type},
		},
	},
};

use crate::{
	expression::{
		compare::{compare_target, compare_widened},
		context::EvalContext,
	},
	stack::{Variable, field_label},
};

pub(crate) fn variable_scalar(ctx: &EvalContext, expr: &VariableExpression) -> Result<(Value, FieldType), ValueError> {
	let variable_name = expr.name();

	if variable_name == "env" {
		return Err(TypeError::Runtime {
			kind: RuntimeErrorKind::VariableIsDataframe {
				name: variable_name.to_string(),
			},
			message: format!(
				"Variable '{}' contains a dataframe and cannot be used directly in scalar expressions",
				variable_name
			),
		}
		.into());
	}

	match ctx.symbols.get(variable_name) {
		Some(Variable::Scalar {
			value,
			field_type,
		}) => {
			let read = match value.clone() {
				Value::Any(inner)
					if matches!(
						inner.as_ref(),
						Value::List(items)
							if items.iter().all(|v| matches!(v, Value::Record(_)))
					) =>
				{
					Some(*inner)
				}
				Value::Enum(value) if is_param(ctx, variable_name) => Some(Value::Utf8(value.variant)),
				_ => None,
			};
			Ok(match read {
				Some(read) => {
					let field_type = FieldType::from(read.get_type());
					(read, field_type)
				}
				None => (value.clone(), field_type.clone()),
			})
		}
		Some(Variable::Rows {
			..
		})
		| Some(Variable::ForIterator {
			..
		})
		| Some(Variable::Closure(_)) => Err(TypeError::Runtime {
			kind: RuntimeErrorKind::VariableIsDataframe {
				name: variable_name.to_string(),
			},
			message: format!(
				"Variable '{}' contains a dataframe and cannot be used directly in scalar expressions",
				variable_name
			),
		}
		.into()),
		None => {
			if let Some(value) = ctx.params.get_named(variable_name) {
				return Ok((value.clone(), FieldType::from(value.get_type())));
			}
			Err(TypeError::Runtime {
				kind: RuntimeErrorKind::VariableNotFound {
					fragment: expr.fragment.clone(),
				},
				message: format!("Variable '{}' is not defined", variable_name),
			}
			.into())
		}
	}
}

fn column_label(column: &LayoutColumn) -> String {
	field_label(&column.name, &column.field_type)
}

fn enum_field(
	ctx: &EvalContext,
	layout: &RowLayout,
	row: Option<&Row>,
	field_name: &str,
) -> Result<Option<Value>, ValueError> {
	let tag_name = format!("{field_name}_tag");
	let Some(column) = layout
		.columns()
		.iter()
		.find(|column| column.name == tag_name && is_sumtype_tag_type(&column.field_type))
	else {
		return Ok(None);
	};
	let Some(id) = column.field_type.sumtype else {
		return Ok(None);
	};
	let tag = match row {
		Some(row) => row.value(column.slot),
		None => Value::none_of(ValueType::Uint8),
	};
	ctx.symbols.enum_variant(id, &tag, &column.name)
}

fn optional(field_type: &FieldType) -> FieldType {
	match &field_type.value_type {
		Some(ValueType::Option(_)) | None => field_type.clone(),
		Some(value_type) => FieldType {
			value_type: Some(ValueType::Option(Box::new(value_type.clone()))),
			..field_type.clone()
		},
	}
}

fn column_value_type(column: &LayoutColumn) -> ValueType {
	column.field_type
		.value_type
		.as_ref()
		.map(|value_type| value_type.inner_type().clone())
		.unwrap_or(ValueType::Any)
}

fn is_param(ctx: &EvalContext, name: &str) -> bool {
	ctx.params.get_named(name).is_some()
		|| name.parse::<usize>().is_ok_and(|index| index > 0 && ctx.params.get_ordinal(index - 1).is_some())
}

pub(crate) fn variable_field_scalar(
	ctx: &EvalContext,
	variable: &VariableExpression,
	field_name: &str,
) -> Result<(Value, FieldType), ValueError> {
	let variable_name = variable.name();
	match ctx.symbols.get(variable_name) {
		Some(Variable::Rows {
			layout,
			rows,
		}) => {
			let row = rows.first();
			match layout.user_columns().find(|column| column.name == field_name) {
				Some(column) => match row {
					Some(row) => Ok((row.value(column.slot), column.field_type.clone())),
					None => Ok((
						Value::none_of(column_value_type(column)),
						optional(&column.field_type),
					)),
				},
				None if let Some(value) = enum_field(ctx, layout, row, field_name)? => {
					let field_type = FieldType::from(value.get_type());
					Ok((value, field_type))
				}
				None => {
					let available: Vec<String> = layout.user_columns().map(column_label).collect();
					Err(TypeError::Runtime {
						kind: RuntimeErrorKind::FieldNotFound {
							variable: variable_name.to_string(),
							field: field_name.to_string(),
							available,
						},
						message: format!(
							"Field '{}' not found on variable '{}'",
							field_name, variable_name
						),
					}
					.into())
				}
			}
		}
		Some(Variable::Scalar {
			..
		})
		| Some(Variable::Closure(_)) => Err(TypeError::Runtime {
			kind: RuntimeErrorKind::FieldNotFound {
				variable: variable_name.to_string(),
				field: field_name.to_string(),
				available: vec![],
			},
			message: format!("Field '{}' not found on variable '{}'", field_name, variable_name),
		}
		.into()),
		Some(Variable::ForIterator {
			..
		}) => Err(TypeError::Runtime {
			kind: RuntimeErrorKind::VariableIsDataframe {
				name: variable_name.to_string(),
			},
			message: format!(
				"Variable '{}' contains a dataframe and cannot be used directly in scalar expressions",
				variable_name
			),
		}
		.into()),
		None => Err(TypeError::Runtime {
			kind: RuntimeErrorKind::VariableNotFound {
				fragment: variable.fragment.clone(),
			},
			message: format!("Variable '{}' is not defined", variable_name),
		}
		.into()),
	}
}

pub(crate) fn list_contains(list: &Value, element: &Value) -> bool {
	let items = match list {
		Value::List(items) | Value::Tuple(items) => items,
		Value::Any(boxed) => match boxed.as_ref() {
			Value::List(items) | Value::Tuple(items) => items,
			_ => return false,
		},
		_ => return false,
	};
	items.iter().any(|item| item == element || equal_widened(item, element))
}

fn equal_widened(item: &Value, element: &Value) -> bool {
	if matches!(item, Value::None { .. }) || matches!(element, Value::None { .. }) {
		return false;
	}
	match compare_target(&item.get_type(), &element.get_type()) {
		None | Some(ValueType::DictionaryId) => false,
		Some(target) => {
			compare_widened(&BinaryOp::Equal, item.clone(), element.clone(), &target).unwrap_or(false)
		}
	}
}

pub(crate) fn is_truthy(value: &Value) -> bool {
	match value {
		Value::Bool(true) => true,
		Value::Bool(false) => false,
		Value::None {
			..
		} => false,
		Value::Int8(0) | Value::Int16(0) | Value::Int32(0) | Value::Int64(0) | Value::Int128(0) => false,
		Value::Uint8(0) | Value::Uint16(0) | Value::Uint32(0) | Value::Uint64(0) | Value::Uint128(0) => false,
		Value::Int8(_) | Value::Int16(_) | Value::Int32(_) | Value::Int64(_) | Value::Int128(_) => true,
		Value::Uint8(_) | Value::Uint16(_) | Value::Uint32(_) | Value::Uint64(_) | Value::Uint128(_) => true,
		Value::Utf8(s) => !s.is_empty(),
		_ => true,
	}
}

pub(crate) fn enforce_value_constraint(
	value: &Value,
	target: &ValueType,
	constraint: &Option<Constraint>,
	fragment: &Fragment,
) -> Result<(), ValueError> {
	let Some(constraint) = constraint else {
		return Ok(());
	};
	if matches!(value, Value::None { .. }) {
		return Ok(());
	}
	let checked = TypeConstraint::with_constraint(target.clone(), constraint.clone());
	checked.coerce(&mut value.clone()).map_err(|mut error| {
		error.0.fragment = fragment.clone();
		error
	})
}

pub(crate) fn wrap_cast_error(err: ValueError, fragment: Fragment, target: &ValueType) -> ValueError {
	if err.0.code.starts_with("CAST_") {
		return err;
	}
	let cause = err.diagnostic();
	let wrapped = if target.is_bool() {
		CastError::InvalidBoolean {
			fragment,
			cause,
		}
	} else if target.is_temporal() {
		CastError::InvalidTemporal {
			fragment,
			target: target.clone(),
			cause,
		}
	} else if target.is_uuid() || *target == ValueType::IdentityId {
		CastError::InvalidUuid {
			fragment,
			target: target.clone(),
			cause,
		}
	} else {
		CastError::InvalidNumber {
			fragment,
			target: target.clone(),
			cause,
		}
	};
	ValueError::from(wrapped)
}

#[cfg(test)]
mod tests;
