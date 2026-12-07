// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::ArrayRef;
use arrow_schema::FieldRef;
use reifydb_core::value::column::factory::float64_with_bitvec;
use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, context::FunctionContext, error::RoutineError,
};
use reifydb_value::value::{
	Value,
	column_view::ColumnView,
	value_type::{ValueType, input_types::InputTypes},
};

use crate::function::{
	math::value::{is_none, numeric_f64},
	support::{
		numeric::{finite, numeric_to_f64},
		options::{Options, optional_return_type, unwrap_options},
	},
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

	fn return_type_of(&self, args: &[(ValueType, bool)]) -> ValueType {
		optional_return_type(ValueType::Float64, args)
	}

	fn execute(
		&self,
		ctx: &mut FunctionContext<'a>,
		args: &[(FieldRef, ArrayRef)],
	) -> Result<(FieldRef, ArrayRef), RoutineError> {
		let unwrapped = match unwrap_options(self, ctx, args)? {
			Options::AllNone(column) => return Ok(column),
			Options::Rows(unwrapped) => unwrapped,
		};
		let data = ColumnView::try_from(&unwrapped.args[0])?;
		let row_count = ctx.row_count;

		if !data.get_type().is_number() {
			return Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 0,
				expected: InputTypes::numeric().expected_at(0).to_vec(),
				actual: data.get_type(),
			});
		}

		let mut result = Vec::with_capacity(row_count);
		let mut res_bitvec = Vec::with_capacity(row_count);

		for i in 0..row_count {
			match numeric_to_f64(&data, i).filter(|_| unwrapped.is_defined(i)) {
				Some(v) => {
					result.push(finite(&ctx.fragment, v.log10())?);
					res_bitvec.push(true);
				}
				None => {
					result.push(0.0);
					res_bitvec.push(false);
				}
			}
		}

		let result = float64_with_bitvec(ctx.fragment.text(), result, res_bitvec);
		unwrapped.restore(result)
	}

	fn execute_value(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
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
