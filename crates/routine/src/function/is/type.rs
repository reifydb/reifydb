// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, context::FunctionContext, error::RoutineError,
};
use reifydb_value::value::{
	Value,
	value_type::{ValueType, type_spec::TypeSpec},
};

pub struct IsType {
	info: RoutineInfo,
}

impl Default for IsType {
	fn default() -> Self {
		Self::new()
	}
}

impl IsType {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("is::type"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for IsType {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Bool
	}

	fn propagates_options(&self) -> bool {
		false
	}

	fn execute(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		let target_type = match &args[1] {
			Value::Any(boxed) => match boxed.as_ref() {
				Value::Type(t) => Some(t.clone()),
				_ => {
					return Err(RoutineError::FunctionInvalidArgumentType {
						function: ctx.fragment.clone(),
						argument_index: 1,
						expected: vec![ValueType::Any],
						actual: TypeSpec::bare(boxed.get_type()),
					});
				}
			},
			Value::None {
				..
			} => None,
			other => {
				return Err(RoutineError::FunctionInvalidArgumentType {
					function: ctx.fragment.clone(),
					argument_index: 1,
					expected: vec![ValueType::Any],
					actual: TypeSpec::bare(other.get_type()),
				});
			}
		};
		let is_match = match target_type {
			None => args[0].is_none(),
			Some(target_type) => !args[0].is_none() && args[0].get_type() == target_type,
		};
		Ok(Value::Bool(is_match))
	}
}

impl Function for IsType {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(2)
	}

	fn type_argument_indexes(&self) -> &[usize] {
		&[1]
	}
}
