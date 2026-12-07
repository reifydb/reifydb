// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::ArrayRef;
use arrow_schema::FieldRef;
use reifydb_core::value::column::factory::int64_with_bitvec;
use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, context::FunctionContext, error::RoutineError,
};
use reifydb_value::value::{Value, value_type::ValueType};

pub struct Now {
	info: RoutineInfo,
}

impl Default for Now {
	fn default() -> Self {
		Self::new()
	}
}

impl Now {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("clock::now"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for Now {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Int64
	}

	fn execute(
		&self,
		ctx: &mut FunctionContext<'a>,
		_args: &[(FieldRef, ArrayRef)],
	) -> Result<(FieldRef, ArrayRef), RoutineError> {
		let millis = ctx.runtime_context.clock.now().to_millis();
		let row_count = ctx.row_count.max(1);
		let data = vec![millis; row_count];
		let bitvec = vec![true; row_count];

		Ok(int64_with_bitvec(ctx.fragment.text(), data, bitvec))
	}

	fn execute_value(&self, ctx: &mut FunctionContext<'a>, _args: &[Value]) -> Result<Value, RoutineError> {
		Ok(Value::Int64(ctx.runtime_context.clock.now().to_millis()))
	}
}

impl Function for Now {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(0)
	}
}
