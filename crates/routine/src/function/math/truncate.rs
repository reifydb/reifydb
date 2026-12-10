// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, context::FunctionContext, error::RoutineError,
};
use reifydb_value::value::{
	Value,
	constraint::{precision::Precision, scale::Scale},
	decimal::Decimal,
	value_type::{ValueType, input_types::InputTypes, type_spec::TypeSpec},
};

pub struct Truncate {
	info: RoutineInfo,
}

impl Default for Truncate {
	fn default() -> Self {
		Self::new()
	}
}

impl Truncate {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("math::truncate"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for Truncate {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, input_types: &[ValueType]) -> ValueType {
		input_types.first().cloned().unwrap_or(ValueType::Float64)
	}

	fn execute(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		match &args[0] {
			Value::Float32(value) => Ok(Value::float32(value.value().trunc())),
			Value::Float64(value) => Ok(Value::float64(value.value().trunc())),
			Value::Decimal(value) => {
				let (precision, scale) = (Precision::MAX, Scale::new(value.scale()));
				Decimal::from_parts(value.trunc(), 0)
					.and_then(|rounded| rounded.fits(precision.value(), scale.value()))
					.map(Value::Decimal)
					.ok_or_else(|| RoutineError::FunctionExecutionFailed {
						function: ctx.fragment.clone(),
						reason: format!(
							"truncate of {value} is out of range for {}",
							ValueType::decimal(precision, scale)
						),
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

impl Function for Truncate {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(1)
	}
}
