// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use ethnum::I256;
use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, context::FunctionContext, error::RoutineError,
};
use reifydb_value::{
	error::TypeError,
	value::{
		Value,
		constraint::precision::Precision,
		decimal::{Decimal, unscaled},
		value_type::{ValueType, type_spec::TypeSpec},
	},
};

use crate::function::{
	math::value::{coerce_value, ensure_numeric_value, is_none},
	support::{
		coerce::{promote_pair, promoted_return_type},
		numeric::{finite, finite_f32},
	},
};

pub struct Power {
	info: RoutineInfo,
}

impl Default for Power {
	fn default() -> Self {
		Self::new()
	}
}

impl Power {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("math::power"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for Power {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn propagates_options(&self) -> bool {
		false
	}

	fn return_type(&self, input_types: &[ValueType]) -> ValueType {
		if input_types.len() >= 2 {
			capacity(promote_pair(input_types[0].clone(), input_types[1].clone()))
		} else {
			ValueType::Float64
		}
	}

	fn return_type_of(&self, args: &[TypeSpec]) -> TypeSpec {
		let promoted = promoted_return_type(&args[..args.len().min(2)]);
		TypeSpec {
			value_type: capacity(promoted.value_type),
			optional: promoted.optional,
		}
	}

	fn execute(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		ensure_numeric_value(ctx, &args[0], 0)?;
		ensure_numeric_value(ctx, &args[1], 1)?;
		let promoted = promote_pair(args[0].get_type(), args[1].get_type());
		if promoted == ValueType::Any {
			if is_none(&args[0]) && is_none(&args[1]) {
				return Ok(Value::none());
			}
			return Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 0,
				expected: vec![],
				actual: TypeSpec::bare(ValueType::Any),
			});
		}
		let result = capacity(promoted.clone());
		let mut cast = Vec::with_capacity(2);
		for value in &args[..2] {
			cast.push(match value {
				Value::None {
					..
				} => None,
				value => Some(coerce_value(ctx, value, &promoted)?),
			});
		}
		let (Some(base), Some(exponent)) = (&cast[0], &cast[1]) else {
			return Ok(Value::none_of(result));
		};
		macro_rules! signed_power {
			($variant:ident, $base:expr, $exponent:expr) => {
				match *$exponent < 0 {
					true => Some(0),
					false => u32::try_from(*$exponent)
						.ok()
						.and_then(|exponent| $base.checked_pow(exponent)),
				}
				.map(Value::$variant)
				.ok_or_else(|| out_of_range(ctx, &promoted))
			};
		}
		macro_rules! unsigned_power {
			($variant:ident, $base:expr, $exponent:expr) => {
				u32::try_from(*$exponent)
					.ok()
					.and_then(|exponent| $base.checked_pow(exponent))
					.map(Value::$variant)
					.ok_or_else(|| out_of_range(ctx, &promoted))
			};
		}
		match (base, exponent) {
			(Value::Int8(base), Value::Int8(exponent)) => signed_power!(Int8, base, exponent),
			(Value::Int16(base), Value::Int16(exponent)) => signed_power!(Int16, base, exponent),
			(Value::Int32(base), Value::Int32(exponent)) => signed_power!(Int32, base, exponent),
			(Value::Int64(base), Value::Int64(exponent)) => signed_power!(Int64, base, exponent),
			(Value::Int128(base), Value::Int128(exponent)) => signed_power!(Int128, base, exponent),
			(Value::Uint8(base), Value::Uint8(exponent)) => unsigned_power!(Uint8, base, exponent),
			(Value::Uint16(base), Value::Uint16(exponent)) => unsigned_power!(Uint16, base, exponent),
			(Value::Uint32(base), Value::Uint32(exponent)) => unsigned_power!(Uint32, base, exponent),
			(Value::Uint64(base), Value::Uint64(exponent)) => unsigned_power!(Uint64, base, exponent),
			(Value::Uint128(base), Value::Uint128(exponent)) => unsigned_power!(Uint128, base, exponent),
			(Value::Float32(base), Value::Float32(exponent)) => {
				finite_f32(&ctx.fragment, base.value().powf(exponent.value())).map(Value::float32)
			}
			(Value::Float64(base), Value::Float64(exponent)) => {
				finite(&ctx.fragment, base.value().powf(exponent.value())).map(Value::float64)
			}
			(Value::Decimal(base), Value::Decimal(exponent)) => {
				let ValueType::Decimal {
					precision,
					scale,
				} = &result
				else {
					unreachable!("math::power cast two decimals to {promoted:?}")
				};
				match exponent.rescale(0) {
					Some(whole) => {
						exact_decimal_power(base, whole.unscaled(), *precision, scale.value())
					}
					None => Decimal::from_f64(base.to_f64().powf(exponent.to_f64()))
						.and_then(|value| value.round_to_scale(scale.value())),
				}
				.and_then(|value| value.fits(precision.value(), scale.value()))
				.map(Value::Decimal)
				.ok_or_else(|| out_of_range(ctx, &result))
			}
			(
				Value::None {
					..
				},
				_,
			)
			| (
				_,
				Value::None {
					..
				},
			) => Ok(Value::none_of(result)),
			(base, exponent) => unreachable!("math::power cast {base:?} and {exponent:?} to {promoted:?}"),
		}
	}
}

fn capacity(promoted: ValueType) -> ValueType {
	match promoted {
		ValueType::Decimal {
			scale,
			..
		} => ValueType::Decimal {
			precision: Precision::MAX,
			scale,
		},
		other => other,
	}
}

fn out_of_range(ctx: &FunctionContext, target: &ValueType) -> RoutineError {
	TypeError::NumberOutOfRange {
		target: target.clone(),
		fragment: ctx.fragment.clone(),
		descriptor: None,
	}
	.into()
}

fn rounds_to_zero(base: &Decimal, exponent: i128, scale: u8) -> bool {
	let magnitude = exponent as f64 * base.to_f64().abs().log10();
	magnitude < 0.5f64.log10() - f64::from(scale) - 1.0
}

fn exact_decimal_power(base: &Decimal, exponent: I256, precision: Precision, scale: u8) -> Option<Decimal> {
	let exponent = i128::try_from(exponent).ok()?;
	let Some(magnitude) = base.checked_pow(u32::try_from(exponent.unsigned_abs()).ok()?) else {
		return rounds_to_zero(base, exponent, scale)
			.then(|| Decimal::from_parts(I256::ZERO, scale, precision))
			.flatten();
	};
	if exponent >= 0 {
		return magnitude.round_to_scale(scale);
	}
	let digits = u32::from(magnitude.scale()) + u32::from(scale);
	let reciprocal = unscaled::divide_half_up(I256::ONE, magnitude.unscaled().wrapping_abs(), digits)?;
	let signed = if magnitude.is_negative() {
		reciprocal.wrapping_neg()
	} else {
		reciprocal
	};
	Decimal::from_parts(signed, scale, precision)
}

impl Function for Power {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(2)
	}
}
