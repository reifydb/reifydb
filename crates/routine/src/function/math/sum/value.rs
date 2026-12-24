// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::value::group::GroupId;
use reifydb_routine_abi::{context::FunctionContext, error::RoutineError};
use reifydb_value::{
	fragment::Fragment,
	value::{
		Value,
		constraint::precision::Precision,
		decimal::Decimal,
		value_type::{ValueType, field::FieldType, input_types::InputTypes, type_spec::TypeSpec},
	},
};

pub(crate) fn declared_split_type(ctx: &FunctionContext, argument_index: usize) -> Option<ValueType> {
	ctx.input_types.get(argument_index).map(|spec| spec.value_type.clone())
}

pub(crate) fn first_input_type(declared: Option<&ValueType>, value: &Value) -> ValueType {
	match declared {
		Some(declared) => declared.clone(),
		None => value.get_type(),
	}
}

pub(crate) fn actual_type(declared: Option<&ValueType>, value: &Value) -> ValueType {
	match (declared, value) {
		(
			_,
			Value::None {
				..
			},
		)
		| (None, _) => value.get_type(),
		(Some(declared), _) => declared.clone(),
	}
}

pub(crate) fn not_numeric(
	function: &Fragment,
	argument_index: usize,
	value: &Value,
	declared: Option<&ValueType>,
) -> RoutineError {
	RoutineError::FunctionInvalidArgumentType {
		function: function.clone(),
		argument_index,
		expected: InputTypes::numeric().expected_at(0).to_vec(),
		actual: TypeSpec::bare(actual_type(declared, value)),
	}
}

pub(crate) fn stored(scale: u8, value: Decimal) -> Decimal {
	if let Some(fitted) = value.fits(Precision::MAX.value(), scale) {
		return fitted;
	}
	let whole_digits = value.digits().saturating_sub(value.scale());
	let widest = scale.max(value.scale()).min(Precision::MAX.value() - whole_digits);
	match value.round_to_scale(widest) {
		Some(rounded) => rounded,
		None => value,
	}
}

pub(crate) fn fitted(value_type: &ValueType, value: Value) -> Value {
	match (value_type, value) {
		(
			_,
			Value::None {
				..
			},
		) => Value::none_of(value_type.clone()),
		(
			ValueType::Decimal {
				precision,
				scale,
			},
			Value::Decimal(value),
		) => Value::Decimal(match value.fits(precision.value(), scale.value()) {
			Some(fitted) => fitted,
			None => stored(scale.value(), value),
		}),
		(_, value) => value,
	}
}

pub(crate) fn accumulator_field(input: &FieldType, output: impl FnOnce(ValueType) -> ValueType) -> FieldType {
	FieldType {
		optional: input.optional,
		..FieldType::from(output(input.value_type.clone()))
	}
}

pub(crate) fn optional_if_none(value_type: ValueType, values: &[(GroupId, Value)]) -> TypeSpec {
	TypeSpec {
		value_type,
		optional: values.iter().any(|(_, value)| value.is_none()),
	}
}
