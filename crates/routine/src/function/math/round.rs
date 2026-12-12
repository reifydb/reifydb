// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use ethnum::I256;
use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, context::FunctionContext, error::RoutineError,
};
use reifydb_value::value::{
	Value,
	constraint::{precision::Precision, scale::Scale},
	decimal::{Decimal, unscaled},
	value_type::{ValueType, input_types::InputTypes, type_spec::TypeSpec},
};

use crate::function::{
	math::value::{integer_to_i32, is_none, rounded_value_type},
	support::{
		numeric::{finite, finite_f32},
		options::optional_return_type,
	},
};

pub struct Round {
	info: RoutineInfo,
}

impl Default for Round {
	fn default() -> Self {
		Self::new()
	}
}

impl Round {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("math::round"),
		}
	}
}

fn round_decimal(value: &Decimal, digits: i32, precision: Precision, scale: Scale) -> Option<Decimal> {
	let scale = scale.value();
	let drop = (scale as i32).saturating_sub(digits);
	if drop <= 0 {
		return value.fits(precision.value(), scale);
	}
	let drop = drop.min(Scale::MAX.value() as i32 + 1) as u8;
	let rounded = unscaled::round_half_up(value.unscaled(), drop);
	let unscaled = if rounded == I256::ZERO {
		I256::ZERO
	} else {
		unscaled::upscale(rounded, drop)?
	};
	Decimal::from_parts(unscaled, scale, precision)?.fits(precision.value(), scale)
}

impl<'a> Routine<FunctionContext<'a>> for Round {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, input_types: &[ValueType]) -> ValueType {
		input_types.first().cloned().unwrap_or(ValueType::Float64)
	}

	fn propagates_options(&self) -> bool {
		false
	}

	fn return_type_of(&self, args: &[TypeSpec]) -> TypeSpec {
		let bare: Vec<ValueType> = args.iter().map(|arg| arg.value_type.clone()).collect();
		optional_return_type(self.return_type(&bare), args)
	}

	fn execute(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		if args.iter().any(is_none) {
			return Ok(Value::none_of(rounded_value_type(ctx, 0, &args[0])));
		}
		if let Some(digits) = args.get(1)
			&& !digits.get_type().is_integer()
		{
			return Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 1,
				expected: vec![
					ValueType::Int8,
					ValueType::Int16,
					ValueType::Int32,
					ValueType::Int64,
					ValueType::Int128,
					ValueType::Uint8,
					ValueType::Uint16,
					ValueType::Uint32,
					ValueType::Uint64,
					ValueType::Uint128,
				],
				actual: TypeSpec::bare(digits.get_type()),
			});
		}
		let digits = |ctx: &FunctionContext| -> Result<i32, RoutineError> {
			match args.get(1) {
				Some(digits) => Ok(integer_to_i32(&ctx.fragment, digits)?.unwrap_or(0)),
				None => Ok(0),
			}
		};
		match &args[0] {
			Value::Float32(value) => {
				let multiplier = 10_f32.powi(digits(ctx)?);
				finite_f32(&ctx.fragment, (value.value() * multiplier).round() / multiplier)
					.map(Value::float32)
			}
			Value::Float64(value) => {
				let multiplier = 10_f64.powi(digits(ctx)?);
				finite(&ctx.fragment, (value.value() * multiplier).round() / multiplier)
					.map(Value::float64)
			}
			Value::Decimal(value) => {
				let declared = rounded_value_type(ctx, 0, &args[0]);
				let rounded = match (declared.precision(), declared.scale()) {
					(Some(precision), Some(scale)) => {
						round_decimal(value, digits(ctx)?, precision, scale)
					}
					_ => None,
				};
				rounded.map(Value::Decimal).ok_or_else(|| RoutineError::FunctionExecutionFailed {
					function: ctx.fragment.clone(),
					reason: format!("round of {value} is out of range for {declared}"),
				})
			}
			other if other.get_type().is_number() => Ok(other.clone()),
			other => Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 0,
				expected: InputTypes::numeric().expected_at(0).to_vec(),
				actual: TypeSpec::bare(other.get_type()),
			}),
		}
	}
}

impl Function for Round {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::AtLeast(1)
	}
}
