// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, context::FunctionContext, error::RoutineError,
};
use reifydb_value::value::{
	Value,
	value_type::{ValueType, type_spec::TypeSpec},
};

fn failed(ctx: &FunctionContext, reason: String) -> RoutineError {
	RoutineError::FunctionExecutionFailed {
		function: ctx.fragment.clone(),
		reason,
	}
}

pub struct Abs {
	info: RoutineInfo,
}

impl Default for Abs {
	fn default() -> Self {
		Self::new()
	}
}

impl Abs {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("math::abs"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for Abs {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, input_types: &[ValueType]) -> ValueType {
		input_types.first().cloned().unwrap_or(ValueType::Float64)
	}

	fn execute(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		macro_rules! signed {
			($variant:ident, $value:expr) => {
				$value.checked_abs().map(Value::$variant).ok_or_else(|| {
					failed(
						ctx,
						format!(
							"the absolute value of {} is out of range for {}",
							$value,
							ValueType::$variant
						),
					)
				})
			};
		}
		match &args[0] {
			Value::Int8(value) => signed!(Int8, value),
			Value::Int16(value) => signed!(Int16, value),
			Value::Int32(value) => signed!(Int32, value),
			Value::Int64(value) => signed!(Int64, value),
			Value::Int128(value) => signed!(Int128, value),
			Value::Uint8(_)
			| Value::Uint16(_)
			| Value::Uint32(_)
			| Value::Uint64(_)
			| Value::Uint128(_) => Ok(args[0].clone()),
			Value::Float32(value) => Ok(Value::float32(value.value().abs())),
			Value::Float64(value) => Ok(Value::float64(value.value().abs())),
			Value::Decimal(value) => Ok(Value::Decimal(value.abs())),
			other => Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 0,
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
					ValueType::Float32,
					ValueType::Float64,
					ValueType::DECIMAL,
				],
				actual: TypeSpec::bare(other.get_type()),
			}),
		}
	}
}

impl Function for Abs {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(1)
	}
}
