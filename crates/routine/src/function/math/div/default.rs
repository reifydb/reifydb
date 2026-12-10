// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::value::arith::ArithOp;
use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, context::FunctionContext, error::RoutineError,
};
use reifydb_value::value::{
	Value,
	value_type::{ValueType, type_spec::TypeSpec},
};

use crate::function::{
	math::arith::{
		dispatch::{ArithShape, arith_return_type_of},
		value::dispatch_fallback_value,
	},
	support::coerce::promote_pair,
};

pub struct DivDefault {
	info: RoutineInfo,
}

impl Default for DivDefault {
	fn default() -> Self {
		Self::new()
	}
}

impl DivDefault {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("math::div_default"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for DivDefault {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn propagates_options(&self) -> bool {
		false
	}

	fn return_type(&self, input_types: &[ValueType]) -> ValueType {
		if input_types.len() >= 2 {
			promote_pair(input_types[0].clone(), input_types[1].clone())
		} else {
			input_types.first().cloned().unwrap_or(ValueType::Float64)
		}
	}

	fn return_type_of(&self, args: &[TypeSpec]) -> TypeSpec {
		arith_return_type_of(args, ArithOp::Div, ArithShape::Fallback)
	}

	fn execute(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		dispatch_fallback_value(ctx, args, ArithOp::Div)?.finite(&ctx.fragment)
	}
}

impl Function for DivDefault {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(3)
	}
}
