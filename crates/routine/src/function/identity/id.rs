// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, context::FunctionContext, error::RoutineError,
};
use reifydb_value::value::{
	Value,
	value_type::{ValueType, type_spec::TypeSpec},
};

pub struct Id {
	info: RoutineInfo,
}

impl Default for Id {
	fn default() -> Self {
		Self::new()
	}
}

impl Id {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("identity::id"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for Id {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::IdentityId
	}

	fn return_type_of(&self, _args: &[TypeSpec]) -> TypeSpec {
		TypeSpec::optional(ValueType::IdentityId)
	}

	fn execute(&self, ctx: &mut FunctionContext<'a>, _args: &[Value]) -> Result<Value, RoutineError> {
		if ctx.identity.is_anonymous() {
			return Ok(Value::none_of(ValueType::IdentityId));
		}

		Ok(Value::IdentityId(ctx.identity))
	}
}

impl Function for Id {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(0)
	}
}
