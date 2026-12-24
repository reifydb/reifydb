// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::value::cast::{cast_scalar, convert::TargetConvert};
use reifydb_routine_abi::{context::FunctionContext, error::RoutineError};
use reifydb_value::{
	fragment::Fragment,
	value::{
		Value,
		constraint::precision::Precision,
		value_type::{ValueType, input_types::InputTypes, type_spec::TypeSpec},
	},
};

pub(crate) fn is_none(value: &Value) -> bool {
	matches!(value, Value::None { .. })
}

pub(crate) fn declared_value_type(ctx: &FunctionContext, argument_index: usize, value: &Value) -> ValueType {
	let own = value.get_type();
	match (ctx.input_types.get(argument_index).map(|spec| &spec.value_type), &own) {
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

pub(crate) fn rounded_value_type(ctx: &FunctionContext, argument_index: usize, value: &Value) -> ValueType {
	let declared = matches!(
		ctx.input_types.get(argument_index).map(|spec| &spec.value_type),
		Some(ValueType::Decimal { .. })
	);
	match declared_value_type(ctx, argument_index, value) {
		ValueType::Decimal {
			precision,
			scale,
		} if !declared => ValueType::Decimal {
			precision: Precision::new(precision.value().saturating_add(1).min(Precision::MAX.value())),
			scale,
		},
		other => other,
	}
}

pub(crate) fn ensure_numeric_value(
	ctx: &FunctionContext,
	value: &Value,
	argument_index: usize,
) -> Result<(), RoutineError> {
	let actual = value.get_type();
	if !actual.is_number() && actual != ValueType::Any {
		return Err(RoutineError::FunctionInvalidArgumentType {
			function: ctx.fragment.clone(),
			argument_index,
			expected: InputTypes::numeric().expected_at(0).to_vec(),
			actual: TypeSpec::bare(actual),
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
		actual: TypeSpec::bare(value.get_type()),
	})
}

pub(crate) fn divisor_result_type(args: &[TypeSpec]) -> TypeSpec {
	let whole = args.iter().all(|arg| {
		matches!(
			arg.value_type,
			ValueType::Int8
				| ValueType::Int16 | ValueType::Int32
				| ValueType::Int64 | ValueType::Int128
				| ValueType::Uint8 | ValueType::Uint16
				| ValueType::Uint32 | ValueType::Uint64
		)
	});
	TypeSpec {
		value_type: ValueType::Int64,
		optional: !whole || args.iter().any(|arg| arg.optional),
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
	Ok(cast_scalar(
		TargetConvert {
			target: None,
		},
		value.clone(),
		target.clone(),
		&ctx.fragment,
	)?)
}
