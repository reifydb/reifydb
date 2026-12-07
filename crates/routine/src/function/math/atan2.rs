// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, context::FunctionContext, error::RoutineError,
};
use reifydb_value::value::{Value, value_type::ValueType};

use crate::function::math::value::numeric_f64;

pub struct Atan2 {
	info: RoutineInfo,
}

impl Default for Atan2 {
	fn default() -> Self {
		Self::new()
	}
}

impl Atan2 {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("math::atan2"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for Atan2 {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Float64
	}

	fn execute(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		let y = numeric_f64(ctx, &args[0], 0)?;
		let x = numeric_f64(ctx, &args[1], 1)?;
		Ok(Value::float64(y.atan2(x)))
	}
}

impl Function for Atan2 {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(2)
	}
}
