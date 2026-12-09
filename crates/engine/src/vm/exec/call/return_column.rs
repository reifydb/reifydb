// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, UInt64Array};
use arrow_schema::FieldRef;
use reifydb_core::value::column::{
	cast::{cast_column_data, cast_scalar, convert::Convert},
	factory,
};
use reifydb_evaluate::stack::strip_dollar_prefix;
use reifydb_rql::nodes::FunctionParameter;
use reifydb_value::{
	error::{FunctionErrorKind, ProcedureErrorKind, TypeError, ValueError},
	fragment::Fragment,
	value::{
		Value,
		column_view::ColumnView,
		constraint::TypeConstraint,
		system_columns::{SystemColumn, system_column, with_system_column},
		value_type::{ValueType, field::FieldType},
	},
};

use crate::error::EngineError;

pub(crate) fn cast_to_declared_return_type(
	ctx: impl Convert + Copy,
	view: &ColumnView<'_>,
	declared: &TypeConstraint,
	name: &str,
	fragment: &Fragment,
) -> Result<(FieldRef, ArrayRef), ValueError> {
	let target = declared.get_type();
	let casted = cast_column_data(ctx, view, target.clone(), fragment.clone())
		.map_err(|err| return_type_mismatch(err, target, name, fragment))?;
	Ok(factory::rename(casted, name))
}

fn return_type_mismatch(err: ValueError, declared: ValueType, name: &str, fragment: &Fragment) -> ValueError {
	EngineError::ReturnTypeMismatch {
		name: name.to_string(),
		declared,
		fragment: fragment.clone(),
		cause: Box::new(err.diagnostic()),
	}
	.into()
}

pub(crate) fn cast_to_parameter_type(
	ctx: impl Convert + Copy,
	parameter: &FunctionParameter,
	argument: (FieldRef, ArrayRef),
) -> Result<(FieldRef, ArrayRef), ValueError> {
	let Some(declared) = &parameter.type_constraint else {
		return Ok(argument);
	};
	let fragment = Fragment::internal(strip_dollar_prefix(parameter.name.text()));
	cast_column_data(ctx, &ColumnView::try_from(&argument)?, declared.get_type(), fragment)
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
	cast_scalar(ctx, value, target.clone(), fragment).map_err(|err| return_type_mismatch(err, target, name, fragment))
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

pub(crate) fn assign_row_numbers_if_absent(columns: RecordBatch) -> Result<RecordBatch, ValueError> {
	if system_column(&columns, SystemColumn::RowNumbers).is_none() && columns.num_rows() > 0 {
		let n = columns.num_rows() as u64;
		let rns: ArrayRef = Arc::new(UInt64Array::from_iter_values(1..=n));
		with_system_column(columns, SystemColumn::RowNumbers, rns)
	} else {
		Ok(columns)
	}
}
