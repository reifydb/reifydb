// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::value::column::factory::from_one;
use reifydb_routine_abi::{Routine, bridge::ValueBridge, context::FunctionContext, error::RoutineError};
use reifydb_value::{
	fragment::Fragment,
	value::{
		Value,
		column_view::ColumnView,
		value_type::{ValueType, input_types::InputTypes},
	},
};

use crate::function::support::coerce::{CoerceMode, coerce_column};

pub(crate) fn bridged<'a, R>(routine: &R, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError>
where
	R: Routine<FunctionContext<'a>> + ?Sized,
{
	<FunctionContext<'a> as ValueBridge>::execute_value(routine, ctx, args)
}

pub(crate) fn is_none(value: &Value) -> bool {
	matches!(value, Value::None { .. })
}

pub(crate) fn bare_value_type(value: &Value) -> ValueType {
	match value {
		Value::None {
			inner,
		} => inner.clone(),
		other => other.get_type(),
	}
}

pub(crate) fn declared_value_type(ctx: &FunctionContext, argument_index: usize, value: &Value) -> ValueType {
	let own = bare_value_type(value);
	match (ctx.input_types.get(argument_index).map(ValueType::inner_type), &own) {
		(
			Some(
				declared @ ValueType::Decimal {
					..
				},
			),
			ValueType::Decimal {
				..
			},
		) => declared.clone(),
		_ => own,
	}
}

pub(crate) fn ensure_numeric_value(
	ctx: &FunctionContext,
	value: &Value,
	argument_index: usize,
) -> Result<(), RoutineError> {
	let actual = bare_value_type(value);
	if !actual.is_number() && actual != ValueType::Any {
		return Err(RoutineError::FunctionInvalidArgumentType {
			function: ctx.fragment.clone(),
			argument_index,
			expected: InputTypes::numeric().expected_at(0).to_vec(),
			actual,
		});
	}
	Ok(())
}

pub(crate) fn number_to_f64(value: &Value) -> Option<f64> {
	match value {
		Value::Int8(v) => Some(*v as f64),
		Value::Int16(v) => Some(*v as f64),
		Value::Int32(v) => Some(*v as f64),
		Value::Int64(v) => Some(*v as f64),
		Value::Int128(v) => Some(*v as f64),
		Value::Uint8(v) => Some(*v as f64),
		Value::Uint16(v) => Some(*v as f64),
		Value::Uint32(v) => Some(*v as f64),
		Value::Uint64(v) => Some(*v as f64),
		Value::Uint128(v) => Some(*v as f64),
		Value::Float32(v) => Some(v.value() as f64),
		Value::Float64(v) => Some(v.value()),
		Value::Decimal(v) => Some(v.to_f64()),
		_ => None,
	}
}

pub(crate) fn numeric_f64(ctx: &FunctionContext, value: &Value, argument_index: usize) -> Result<f64, RoutineError> {
	number_to_f64(value).ok_or_else(|| RoutineError::FunctionInvalidArgumentType {
		function: ctx.fragment.clone(),
		argument_index,
		expected: InputTypes::numeric().expected_at(0).to_vec(),
		actual: value.get_type(),
	})
}

pub(crate) fn divisor_result_type(input_types: &[ValueType]) -> ValueType {
	let whole = input_types.iter().all(|value_type| {
		matches!(
			value_type,
			ValueType::Int8
				| ValueType::Int16 | ValueType::Int32
				| ValueType::Int64 | ValueType::Int128
				| ValueType::Uint8 | ValueType::Uint16
				| ValueType::Uint32 | ValueType::Uint64
		)
	});
	if whole {
		ValueType::Int64
	} else {
		ValueType::Option(Box::new(ValueType::Int64))
	}
}

pub(crate) fn integer_to_i128(value: &Value) -> Option<i128> {
	match value {
		Value::Int8(v) => Some(*v as i128),
		Value::Int16(v) => Some(*v as i128),
		Value::Int32(v) => Some(*v as i128),
		Value::Int64(v) => Some(*v as i128),
		Value::Int128(v) => Some(*v),
		Value::Uint8(v) => Some(*v as i128),
		Value::Uint16(v) => Some(*v as i128),
		Value::Uint32(v) => Some(*v as i128),
		Value::Uint64(v) => Some(*v as i128),
		_ => None,
	}
}

pub(crate) fn integer_to_i32(function: &Fragment, value: &Value) -> Result<Option<i32>, RoutineError> {
	let out_of_range = |shown: String| RoutineError::FunctionExecutionFailed {
		function: function.clone(),
		reason: format!("{shown} is out of range for {}", ValueType::Int32),
	};
	if let Value::Uint128(wide) = value {
		return i32::try_from(*wide).map(Some).map_err(|_| out_of_range(wide.to_string()));
	}
	match integer_to_i128(value) {
		None => Ok(None),
		Some(wide) => i32::try_from(wide).map(Some).map_err(|_| out_of_range(wide.to_string())),
	}
}

pub(crate) fn coerce_value(ctx: &FunctionContext, value: &Value, target: &ValueType) -> Result<Value, RoutineError> {
	if value.get_type() == *target {
		return Ok(value.clone());
	}
	let column = from_one("", value.clone());
	let cast = coerce_column(ctx, &ColumnView::try_from(&column)?, target.clone(), CoerceMode::Error)?;
	Ok(ColumnView::try_from(&cast)?.get_value(0))
}
