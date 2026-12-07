// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::ArrayRef;
use arrow_schema::FieldRef;
use reifydb_core::value::column::factory::int64_with_bitvec;
use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, broadcast::row_of, context::FunctionContext,
	error::RoutineError,
};
use reifydb_value::value::{
	Value,
	column_view::{ColumnView, ViewData},
	container::wide_int_array::wide_at,
	value_type::ValueType,
};

use crate::function::math::value::{divisor_result_type, integer_to_i128};

pub struct Gcd {
	info: RoutineInfo,
}

impl Default for Gcd {
	fn default() -> Self {
		Self::new()
	}
}

impl Gcd {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("math::gcd"),
		}
	}
}

fn failed(ctx: &FunctionContext, reason: String) -> RoutineError {
	RoutineError::FunctionExecutionFailed {
		function: ctx.fragment.clone(),
		reason,
	}
}

fn numeric_to_i128(data: &ColumnView, i: usize) -> Option<i128> {
	let i = row_of(data.len(), i);
	match &data.data {
		ViewData::Int8(c) => c.values().get(i).map(|&v| v as i128),
		ViewData::Int16(c) => c.values().get(i).map(|&v| v as i128),
		ViewData::Int32(c) => c.values().get(i).map(|&v| v as i128),
		ViewData::Int64(c) => c.values().get(i).map(|&v| v as i128),
		ViewData::Int128(c) => wide_at::<i128>(c, i),
		ViewData::Uint8(c) => c.values().get(i).map(|&v| v as i128),
		ViewData::Uint16(c) => c.values().get(i).map(|&v| v as i128),
		ViewData::Uint32(c) => c.values().get(i).map(|&v| v as i128),
		ViewData::Uint64(c) => c.values().get(i).map(|&v| v as i128),
		_ => None,
	}
}

fn compute_gcd(mut a: u128, mut b: u128) -> u128 {
	while b != 0 {
		let t = b;
		b = a % b;
		a = t;
	}
	a
}

impl<'a> Routine<FunctionContext<'a>> for Gcd {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, input_types: &[ValueType]) -> ValueType {
		divisor_result_type(input_types)
	}

	fn execute(
		&self,
		ctx: &mut FunctionContext<'a>,
		args: &[(FieldRef, ArrayRef)],
	) -> Result<(FieldRef, ArrayRef), RoutineError> {
		let a_data = ColumnView::try_from(&args[0])?;
		let b_data = ColumnView::try_from(&args[1])?;
		let row_count = ctx.row_count;

		let expected_types = vec![
			ValueType::Int8,
			ValueType::Int16,
			ValueType::Int32,
			ValueType::Int64,
			ValueType::Uint8,
			ValueType::Uint16,
			ValueType::Uint32,
			ValueType::Uint64,
		];
		if !a_data.get_type().is_number() {
			return Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 0,
				expected: expected_types,
				actual: a_data.get_type(),
			});
		}
		if !b_data.get_type().is_number() {
			return Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 1,
				expected: expected_types,
				actual: b_data.get_type(),
			});
		}

		let mut result = Vec::with_capacity(row_count);
		let mut res_bitvec = Vec::with_capacity(row_count);

		for i in 0..row_count {
			match (numeric_to_i128(&a_data, i), numeric_to_i128(&b_data, i)) {
				(Some(a), Some(b)) => {
					let divisor = compute_gcd(a.unsigned_abs(), b.unsigned_abs());
					result.push(i64::try_from(divisor).map_err(|_| {
						failed(
							ctx,
							format!(
								"the greatest common divisor of {a} and {b} is out of range for {}",
								ValueType::Int64
							),
						)
					})?);
					res_bitvec.push(true);
				}
				_ => {
					result.push(0);
					res_bitvec.push(false);
				}
			}
		}

		Ok(int64_with_bitvec(ctx.fragment.text(), result, res_bitvec))
	}

	fn execute_value(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		let expected_types = vec![
			ValueType::Int8,
			ValueType::Int16,
			ValueType::Int32,
			ValueType::Int64,
			ValueType::Uint8,
			ValueType::Uint16,
			ValueType::Uint32,
			ValueType::Uint64,
		];
		if !args[0].get_type().is_number() {
			return Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 0,
				expected: expected_types,
				actual: args[0].get_type(),
			});
		}
		if !args[1].get_type().is_number() {
			return Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 1,
				expected: expected_types,
				actual: args[1].get_type(),
			});
		}
		let (Some(a), Some(b)) = (integer_to_i128(&args[0]), integer_to_i128(&args[1])) else {
			return Ok(Value::none_of(ValueType::Int64));
		};
		let divisor = compute_gcd(a.unsigned_abs(), b.unsigned_abs());
		i64::try_from(divisor).map(Value::Int64).map_err(|_| {
			failed(
				ctx,
				format!(
					"the greatest common divisor of {a} and {b} is out of range for {}",
					ValueType::Int64
				),
			)
		})
	}
}

impl Function for Gcd {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(2)
	}
}
