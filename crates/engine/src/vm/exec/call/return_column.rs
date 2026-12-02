// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, UInt64Array};
use arrow_schema::FieldRef;
use reifydb_core::value::column::{
	builder::ColumnBuilder,
	cast::{cast_column_data, convert::Convert},
	factory,
};
use reifydb_evaluate::{expression::branch::BranchLayout, stack::strip_dollar_prefix};
use reifydb_rql::nodes::FunctionParameter;
use reifydb_value::{
	error::{FunctionErrorKind, ProcedureErrorKind, TypeError, ValueError},
	fragment::Fragment,
	value::{
		Value,
		column_view::ColumnView,
		constraint::TypeConstraint,
		system_columns::{SystemColumn, system_column, with_system_column},
		value_type::ValueType,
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

pub(crate) fn untyped_return_column(
	values: Vec<Value>,
	name: &str,
	fragment: &Fragment,
) -> Result<(FieldRef, ArrayRef), ValueError> {
	let mut layout: Option<BranchLayout> = None;
	for value in &values {
		let fits_any = matches!(
			value,
			Value::None {
				inner: ValueType::Any
			}
		);
		let named_type = [(name, value.get_type(), fits_any)];
		let Some(expected) = layout.as_mut() else {
			layout = Some(BranchLayout::new(named_type));
			continue;
		};
		expected.admit(named_type, fragment)?;
	}
	let column_type = values
		.iter()
		.find(|value| !matches!(value, Value::None { .. }))
		.or(values.first())
		.map(Value::get_type)
		.unwrap_or(ValueType::Any);
	let mut data = ColumnBuilder::with_capacity(column_type, values.len());
	for value in values {
		data.push_value(value);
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
