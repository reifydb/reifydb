// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, context::FunctionContext, error::RoutineError,
};
use reifydb_value::value::{Value, value_type::ValueType};

use crate::function::math::value::numeric_f64;

pub struct ApproxFloat8 {
	info: RoutineInfo,
}

impl Default for ApproxFloat8 {
	fn default() -> Self {
		Self::new()
	}
}

impl ApproxFloat8 {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("math::approx_float64"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for ApproxFloat8 {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Float64
	}

	fn execute(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		Ok(Value::float64(numeric_f64(ctx, &args[0], 0)?))
	}
}

impl Function for ApproxFloat8 {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(1)
	}
}
