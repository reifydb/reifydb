// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, context::FunctionContext, error::RoutineError,
};
use reifydb_value::value::{Value, time::Time, value_type::ValueType};

use crate::function::duration::integer::{ensure_integer, integer_i32};

fn failed(ctx: &FunctionContext, reason: String) -> RoutineError {
	RoutineError::FunctionExecutionFailed {
		function: ctx.fragment.clone(),
		reason,
	}
}

pub struct TimeNew {
	info: RoutineInfo,
}

impl Default for TimeNew {
	fn default() -> Self {
		Self::new()
	}
}

impl TimeNew {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("time::new"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for TimeNew {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Time
	}

	fn execute(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		for (argument_index, arg) in args.iter().enumerate().take(4) {
			ensure_integer(&ctx.fragment, argument_index, arg)?;
		}
		let h = integer_i32(&ctx.fragment, 0, &args[0])?;
		let m = integer_i32(&ctx.fragment, 1, &args[1])?;
		let s = integer_i32(&ctx.fragment, 2, &args[2])?;
		let n = match args.get(3) {
			Some(arg) => integer_i32(&ctx.fragment, 3, arg)?,
			None => 0,
		};
		u32::try_from(h)
			.ok()
			.zip(u32::try_from(m).ok())
			.zip(u32::try_from(s).ok())
			.zip(u32::try_from(n).ok())
			.and_then(|(((h, m), s), n)| Time::new(h, m, s, n))
			.map(Value::Time)
			.ok_or_else(|| failed(ctx, format!("{h}:{m}:{s}.{n} is not a time of day")))
	}
}

impl Function for TimeNew {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Range(3, 4)
	}
}
