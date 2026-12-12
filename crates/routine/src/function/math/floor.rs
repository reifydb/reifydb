// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, context::FunctionContext, error::RoutineError,
};
use reifydb_value::value::{
	Value,
	decimal::Decimal,
	value_type::{ValueType, input_types::InputTypes, type_spec::TypeSpec},
};

use crate::function::math::value::rounded_value_type;

pub struct Floor {
	info: RoutineInfo,
}

impl Default for Floor {
	fn default() -> Self {
		Self::new()
	}
}

impl Floor {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("math::floor"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for Floor {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, input_types: &[ValueType]) -> ValueType {
		input_types.first().cloned().unwrap_or(ValueType::Float64)
	}

	fn execute(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		match &args[0] {
			Value::Float32(value) => Ok(Value::float32(value.value().floor())),
			Value::Float64(value) => Ok(Value::float64(value.value().floor())),
			Value::Decimal(value) => {
				let declared = rounded_value_type(ctx, 0, &args[0]);
				let fitted = match (declared.precision(), declared.scale()) {
					(Some(precision), Some(scale)) => {
						Decimal::from_parts(value.floor(), 0, precision).and_then(|rounded| {
							rounded.fits(precision.value(), scale.value())
						})
					}
					_ => None,
				};
				fitted.map(Value::Decimal).ok_or_else(|| RoutineError::FunctionExecutionFailed {
					function: ctx.fragment.clone(),
					reason: format!("floor of {value} is out of range for {declared}"),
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

impl Function for Floor {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(1)
	}
}
