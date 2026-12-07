// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, context::FunctionContext, error::RoutineError,
};
use reifydb_value::value::{Value, value_type::ValueType};

use crate::function::math::value::numeric_f64;

pub struct Sign {
	info: RoutineInfo,
}

impl Default for Sign {
	fn default() -> Self {
		Self::new()
	}
}

impl Sign {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("math::sign"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for Sign {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Int32
	}

	fn execute(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		let value = numeric_f64(ctx, &args[0], 0)?;
		let sign = if value > 0.0 {
			1i32
		} else if value < 0.0 {
			-1i32
		} else {
			0i32
		};
		Ok(Value::Int32(sign))
	}
}

impl Function for Sign {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(1)
	}
}
