// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, context::FunctionContext, error::RoutineError,
};
use reifydb_value::value::{
	Value,
	value_type::{ValueType, type_spec::TypeSpec},
};

use crate::function::duration::integer::integer_i64;

pub struct DurationScale {
	info: RoutineInfo,
}

impl Default for DurationScale {
	fn default() -> Self {
		Self::new()
	}
}

impl DurationScale {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("duration::scale"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for DurationScale {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Duration
	}

	fn execute(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		match &args[0] {
			Value::Duration(dur) => {
				let scalar = integer_i64(&ctx.fragment, 1, &args[1])?;
				Ok(Value::Duration(dur.try_mul(scalar)?))
			}
			other => Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 0,
				expected: vec![ValueType::Duration],
				actual: TypeSpec::bare(other.get_type()),
			}),
		}
	}
}

impl Function for DurationScale {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(2)
	}
}
