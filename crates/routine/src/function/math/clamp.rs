// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::fmt::Display;

use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, context::FunctionContext, error::RoutineError,
};
use reifydb_value::value::{
	Value,
	value_type::{ValueType, type_spec::TypeSpec},
};

use crate::function::{
	math::value::{coerce_value, ensure_numeric_value, is_none},
	support::coerce::{promote_all, promoted_return_type},
};

pub struct Clamp {
	info: RoutineInfo,
}

impl Default for Clamp {
	fn default() -> Self {
		Self::new()
	}
}

impl Clamp {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("math::clamp"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for Clamp {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn propagates_options(&self) -> bool {
		false
	}

	fn return_type(&self, input_types: &[ValueType]) -> ValueType {
		if input_types.len() >= 3
			&& input_types[0].is_number()
			&& input_types[1].is_number()
			&& input_types[2].is_number()
		{
			promote_all(input_types.iter().take(3).cloned())
		} else {
			ValueType::Float64
		}
	}

	fn return_type_of(&self, args: &[TypeSpec]) -> TypeSpec {
		promoted_return_type(&args[..args.len().min(3)])
	}

	fn execute(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		let operands = &args[..3];
		for (argument_index, value) in operands.iter().enumerate() {
			ensure_numeric_value(ctx, value, argument_index)?;
		}
		let promoted = promote_all(operands.iter().map(Value::get_type));
		if promoted == ValueType::Any {
			if operands.iter().all(is_none) {
				return Ok(Value::none());
			}
			return Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 0,
				expected: vec![],
				actual: TypeSpec::bare(ValueType::Any),
			});
		}
		let mut cast = Vec::with_capacity(3);
		for value in operands {
			cast.push(match value {
				Value::None {
					..
				} => None,
				value => Some(coerce_value(ctx, value, &promoted)?),
			});
		}
		let (Some(value), Some(low), Some(high)) = (&cast[0], &cast[1], &cast[2]) else {
			return Ok(Value::none_of(promoted));
		};
		macro_rules! clamp_same {
			($($variant:ident),* $(,)?) => {
				match (value, low, high) {
					$(
						(Value::$variant(value), Value::$variant(low), Value::$variant(high)) => {
							clamp_value(ctx, value, low, high).map(Value::$variant)
						}
					)*
					(Value::Float32(value), Value::Float32(low), Value::Float32(high)) => {
						clamp_value(ctx, &value.value(), &low.value(), &high.value()).map(Value::float32)
					}
					(Value::Float64(value), Value::Float64(low), Value::Float64(high)) => {
						clamp_value(ctx, &value.value(), &low.value(), &high.value()).map(Value::float64)
					}
					(Value::None { .. }, _, _) | (_, Value::None { .. }, _) | (_, _, Value::None { .. }) => {
						Ok(Value::none_of(promoted))
					}
					(value, low, high) => {
						unreachable!("math::clamp cast {value:?}, {low:?} and {high:?} to {promoted:?}")
					}
				}
			};
		}
		clamp_same!(Int8, Int16, Int32, Int64, Int128, Uint8, Uint16, Uint32, Uint64, Uint128, Decimal)
	}
}

fn clamp_value<T>(ctx: &FunctionContext, value: &T, low: &T, high: &T) -> Result<T, RoutineError>
where
	T: PartialOrd + Clone + Display,
{
	if low > high {
		return Err(RoutineError::FunctionExecutionFailed {
			function: ctx.fragment.clone(),
			reason: format!("clamp lower bound {} exceeds upper bound {}", low, high),
		});
	}
	Ok(if value < low {
		low.clone()
	} else if value > high {
		high.clone()
	} else {
		value.clone()
	})
}

impl Function for Clamp {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(3)
	}
}
