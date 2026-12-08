// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, UInt64Array};
use arrow_schema::FieldRef;
use reifydb_codec::row::layout::RowLayout;
use reifydb_core::value::column::{
	builder::ColumnBuilder,
	cast::{cast_column_data, convert::Convert},
	factory,
};
use reifydb_evaluate::{stack::strip_dollar_prefix, tree::row::overlay_row};
use reifydb_routine_abi::value_call::collect_batch;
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
	let casted = cast_column_data(ctx, view, target.clone(), fragment.clone()).map_err(|err| {
		EngineError::ReturnTypeMismatch {
			name: name.to_string(),
			declared: target,
			fragment: fragment.clone(),
			cause: Box::new(err.diagnostic()),
		}
	})?;
	Ok(factory::rename(casted, name))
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
	if parameter.type_constraint.is_none() {
		return Ok(value);
	}
	let argument_type = match argument_type.value_type {
		None | Some(ValueType::Any) => FieldType::from(value.get_type()),
		Some(_) => argument_type.clone(),
	};
	let layout = RowLayout::overlay([(strip_dollar_prefix(parameter.name.text()).to_string(), argument_type)])?;
	let batch = collect_batch(&layout, &[overlay_row([value])])?;
	let argument = (batch.schema_ref().field(0).clone().into(), batch.column(0).clone());
	let cast = cast_to_parameter_type(ctx, parameter, argument)?;
	Ok(ColumnView::try_from(&cast)?.get_value(0))
}

pub(crate) fn declared_return_value(
	ctx: impl Convert + Copy,
	value: Value,
	declared: &TypeConstraint,
	name: &str,
	fragment: &Fragment,
) -> Result<Value, ValueError> {
	let column = declared_return_column(ctx, vec![value], declared, name, fragment)?;
	Ok(ColumnView::try_from(&column)?.get_value(0))
}

pub(crate) fn declared_return_column(
	ctx: impl Convert + Copy,
	values: Vec<Value>,
	declared: &TypeConstraint,
	name: &str,
	fragment: &Fragment,
) -> Result<(FieldRef, ArrayRef), ValueError> {
	let results = results_column(&values, name)?;
	match cast_to_declared_return_type(ctx, &ColumnView::try_from(&results)?, declared, name, fragment) {
		Ok(casted) => {
			let mut data = ColumnBuilder::with_capacity(declared.get_type(), values.len());
			data.extend(&ColumnView::try_from(&casted)?)?;
			Ok(data.finish(name))
		}
		Err(_) => declared_return_column_per_value(ctx, values, declared, name, fragment),
	}
}

fn results_column(values: &[Value], name: &str) -> Result<(FieldRef, ArrayRef), ValueError> {
	let wrapped = |value: &Value| {
		matches!(value, Value::Any(_) | Value::List(_) | Value::Record(_) | Value::Tuple(_) | Value::Type(_))
	};
	let mut types = values.iter().filter(|value| !matches!(value, Value::None { .. })).map(Value::get_type);
	let uniform = match types.next() {
		Some(first) if !values.iter().any(wrapped) && types.all(|ty| ty == first) => Some(first),
		_ => None,
	};
	let any = uniform.is_none();
	let mut data = ColumnBuilder::with_capacity(uniform.unwrap_or(ValueType::Any), values.len());
	for value in values {
		match value {
			Value::None {
				..
			} => data.push_none(),
			value if any && !wrapped(value) => data.push_value(Value::Any(Box::new(value.clone()))),
			value => data.push_value(value.clone()),
		}
	}
	Ok(data.finish(name))
}

fn declared_return_column_per_value(
	ctx: impl Convert + Copy,
	values: Vec<Value>,
	declared: &TypeConstraint,
	name: &str,
	fragment: &Fragment,
) -> Result<(FieldRef, ArrayRef), ValueError> {
	let mut data = ColumnBuilder::with_capacity(declared.get_type(), values.len());
	for value in values {
		let single = factory::from_one(name, value);
		let casted =
			cast_to_declared_return_type(ctx, &ColumnView::try_from(&single)?, declared, name, fragment)?;
		data.extend(&ColumnView::try_from(&casted)?)?;
	}
	Ok(data.finish(name))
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
