// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::ArrayRef;
use arrow_schema::FieldRef;
use reifydb_core::value::column::arith::ArithOp;
use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, context::FunctionContext, error::RoutineError,
};
use reifydb_value::value::{Value, value_type::ValueType};

use crate::function::{
	math::arith::{
		dispatch::{ArithShape, BasicStrategy, arith_return_type_of, dispatch_two},
		value::dispatch_two_value,
	},
	support::coerce::promote_pair,
};

pub struct DivNone {
	info: RoutineInfo,
}

impl Default for DivNone {
	fn default() -> Self {
		Self::new()
	}
}

impl DivNone {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("math::div_none"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for DivNone {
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

	fn return_type_of(&self, args: &[(ValueType, bool)]) -> ValueType {
		match arith_return_type_of(args, ArithOp::Div, ArithShape::Two) {
			value_type @ ValueType::Option(_) => value_type,
			value_type => ValueType::Option(Box::new(value_type)),
		}
	}

	fn execute(
		&self,
		ctx: &mut FunctionContext<'a>,
		args: &[(FieldRef, ArrayRef)],
	) -> Result<(FieldRef, ArrayRef), RoutineError> {
		dispatch_two(ctx, args, ArithOp::Div, BasicStrategy::None)
	}

	fn execute_value(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		Ok(dispatch_two_value(self, ctx, args, ArithOp::Div, BasicStrategy::None)?.value())
	}
}

impl Function for DivNone {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(2)
	}
}
