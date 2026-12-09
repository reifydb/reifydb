// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::value::cast::{cast_scalar, convert::Convert};
use reifydb_evaluate::stack::strip_dollar_prefix;
use reifydb_rql::nodes::FunctionParameter;
use reifydb_value::{
	error::{FunctionErrorKind, ProcedureErrorKind, TypeError, ValueError},
	fragment::Fragment,
	value::{
		Value,
		constraint::TypeConstraint,
		value_type::{ValueType, field::FieldType},
	},
};

use crate::error::EngineError;

fn return_type_mismatch(err: ValueError, declared: ValueType, name: &str, fragment: &Fragment) -> ValueError {
	EngineError::ReturnTypeMismatch {
		name: name.to_string(),
		declared,
		fragment: fragment.clone(),
		cause: Box::new(err.diagnostic()),
	}
	.into()
}

pub(crate) fn cast_value_to_parameter_type(
	ctx: impl Convert + Copy,
	parameter: &FunctionParameter,
	value: Value,
	argument_type: &FieldType,
) -> Result<Value, ValueError> {
	let Some(declared) = &parameter.type_constraint else {
		return Ok(value);
	};
	let target = declared.get_type();
	let source = match &argument_type.value_type {
		None | Some(ValueType::Any) => None,
		Some(value_type) => Some(value_type.inner_type()),
	};
	if !matches!(value, Value::None { .. }) && source == Some(target.inner_type()) {
		return Ok(value);
	}
	let fragment = Fragment::internal(strip_dollar_prefix(parameter.name.text()));
	cast_scalar(ctx, value, target, &fragment)
}

pub(crate) fn declared_return_value(
	ctx: impl Convert + Copy,
	value: Value,
	declared: &TypeConstraint,
	name: &str,
	fragment: &Fragment,
) -> Result<Value, ValueError> {
	let target = declared.get_type();
	cast_scalar(ctx, value, target.clone(), fragment)
		.map_err(|err| return_type_mismatch(err, target, name, fragment))
}

pub(crate) fn check_arity(
	parameters: &[FunctionParameter],
	given: usize,
	name: &str,
	fragment: &Fragment,
) -> Result<(), ValueError> {
	if given == parameters.len() {
		return Ok(());
	}
	Err(TypeError::Function {
		kind: FunctionErrorKind::ArityMismatch {
			expected: parameters.len(),
			actual: given,
		},
		message: format!("function {} expects {} arguments, got {}", name, parameters.len(), given),
		fragment: fragment.clone(),
	}
	.into())
}

pub(crate) fn unknown_procedure_error(func_name: &str, name: &Fragment) -> ValueError {
	TypeError::Procedure {
		kind: ProcedureErrorKind::UndefinedProcedure {
			name: func_name.to_string(),
		},
		message: format!("Unknown procedure: {}", func_name),
		fragment: name.clone(),
	}
	.into()
}
