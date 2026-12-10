// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, context::FunctionContext, error::RoutineError,
};
use reifydb_value::value::{
	Value,
	value_type::{ValueType, type_spec::TypeSpec},
};

use crate::function::{
	math::value::{is_none, numeric_f64},
	support::{numeric::finite, options::optional_return_type},
};

pub struct Log10 {
	info: RoutineInfo,
}

impl Default for Log10 {
	fn default() -> Self {
		Self::new()
	}
}

impl Log10 {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("math::log10"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for Log10 {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Float64
	}

	fn propagates_options(&self) -> bool {
		false
	}

	fn return_type_of(&self, args: &[TypeSpec]) -> TypeSpec {
		optional_return_type(ValueType::Float64, args)
	}

	fn execute(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		if is_none(&args[0]) {
			return Ok(Value::none_of(ValueType::Float64));
		}
		let value = numeric_f64(ctx, &args[0], 0)?;
		finite(&ctx.fragment, value.log10()).map(Value::float64)
	}
}

impl Function for Log10 {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(1)
	}
}
