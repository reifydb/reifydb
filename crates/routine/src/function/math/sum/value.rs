// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::value::column::view::group_by::GroupId;
use reifydb_routine_abi::{context::FunctionContext, error::RoutineError};
use reifydb_value::{
	fragment::Fragment,
	value::{
		Value,
		constraint::precision::Precision,
		decimal::Decimal,
		value_type::{ValueType, field::FieldType, input_types::InputTypes},
	},
};

pub(crate) fn input_type(value: &Value) -> ValueType {
	match value {
		Value::None {
			inner,
		} => inner.clone(),
		other => other.get_type(),
	}
}

pub(crate) fn column_type(value: &Value) -> ValueType {
	match value {
		Value::None {
			inner:
				ValueType::Any
				| ValueType::Digest {
					..
				}
				| ValueType::List(_)
				| ValueType::Record(_)
				| ValueType::Tuple(_),
		} => value.get_type(),
		other => input_type(other),
	}
}

pub(crate) fn split_type(declared: &ValueType) -> ValueType {
	match declared {
		ValueType::Option(inner) if !matches!(**inner, ValueType::Any | ValueType::Digest { .. }) => {
			inner.as_ref().clone()
		}
		other => other.clone(),
	}
}

pub(crate) fn declared_split_type(ctx: &FunctionContext, argument_index: usize) -> Option<ValueType> {
	ctx.input_types.get(argument_index).map(split_type)
}

pub(crate) fn first_input_type(declared: Option<&ValueType>, value: &Value) -> ValueType {
	match declared {
		Some(declared) => declared.inner_type().clone(),
		None => input_type(value),
	}
}

pub(crate) fn declared_input_type(declared: &mut Option<ValueType>) -> Option<ValueType> {
	declared.take().map(|declared| declared.inner_type().clone())
}

pub(crate) fn actual_type(declared: Option<&ValueType>, value: &Value) -> ValueType {
	match (declared, value) {
		(
			_,
			Value::None {
				..
			},
		)
		| (None, _) => column_type(value),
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
		actual: actual_type(declared, value),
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
				scale,
				..
			},
			Value::Decimal(value),
		) => Value::Decimal(stored(scale.value(), value)),
		(_, value) => value,
	}
}

pub(crate) fn accumulator_field(
	input: &FieldType,
	untyped: ValueType,
	output: impl FnOnce(ValueType) -> ValueType,
) -> FieldType {
	let (bare, optional) = match &input.value_type {
		Some(value_type) => (value_type.inner_type().clone(), value_type.is_option()),
		None => (untyped, true),
	};
	let value_type = output(bare);
	FieldType::from(match optional {
		true => ValueType::Option(Box::new(value_type)),
		false => value_type,
	})
}

pub(crate) fn optional_if_none(value_type: ValueType, values: &[(GroupId, Value)]) -> ValueType {
	match values.iter().any(|(_, value)| matches!(value, Value::None { .. })) {
		true => ValueType::Option(Box::new(value_type)),
		false => value_type,
	}
}
