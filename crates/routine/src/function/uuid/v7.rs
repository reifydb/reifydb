// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, context::FunctionContext, error::RoutineError,
};
use reifydb_value::value::{
	Value,
	uuid::Uuid7,
	value_type::{ValueType, type_spec::TypeSpec},
};
use uuid::Uuid;

pub struct UuidV7 {
	info: RoutineInfo,
}

impl Default for UuidV7 {
	fn default() -> Self {
		Self::new()
	}
}

impl UuidV7 {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("uuid::v7"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for UuidV7 {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Uuid7
	}

	fn propagates_options(&self) -> bool {
		false
	}

	fn return_type_of(&self, args: &[TypeSpec]) -> TypeSpec {
		TypeSpec {
			value_type: ValueType::Uuid7,
			optional: args.iter().any(|arg| arg.optional),
		}
	}

	fn execute(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		let Some(arg) = args.first() else {
			return Ok(Value::Uuid7(Uuid7::generate(&ctx.runtime_context.clock, &ctx.runtime_context.rng)));
		};
		match arg {
			Value::Utf8(text) => {
				let parsed =
					Uuid::parse_str(text).map_err(|e| RoutineError::FunctionExecutionFailed {
						function: ctx.fragment.clone(),
						reason: format!("invalid UUID string '{}': {}", text, e),
					})?;
				if parsed.get_version_num() != 7 {
					return Err(RoutineError::FunctionExecutionFailed {
						function: ctx.fragment.clone(),
						reason: format!("expected UUID v7, got v{}", parsed.get_version_num()),
					});
				}
				Ok(Value::Uuid7(Uuid7::from(parsed)))
			}
			Value::None {
				inner: ValueType::Utf8,
			} => Ok(Value::none_of(ValueType::Uuid7)),
			other => Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 0,
				expected: vec![ValueType::Utf8],
				actual: ctx
					.input_types
					.first()
					.cloned()
					.unwrap_or_else(|| TypeSpec::bare(other.get_type())),
			}),
		}
	}
}

impl Function for UuidV7 {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Range(0, 1)
	}

	fn answers_alike_when_repeated(&self) -> bool {
		false
	}
}
