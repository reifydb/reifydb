// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, context::FunctionContext, error::RoutineError,
};
use reifydb_value::value::{
	Value,
	value_type::{ValueType, type_spec::TypeSpec},
};

use crate::function::math::value::{divisor_result_type, integer_to_i128};

pub struct Lcm {
	info: RoutineInfo,
}

impl Default for Lcm {
	fn default() -> Self {
		Self::new()
	}
}

impl Lcm {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("math::lcm"),
		}
	}
}

fn failed(ctx: &FunctionContext, reason: String) -> RoutineError {
	RoutineError::FunctionExecutionFailed {
		function: ctx.fragment.clone(),
		reason,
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

fn compute_lcm(a: i128, b: i128) -> Option<u128> {
	if a == 0 || b == 0 {
		return Some(0);
	}
	let a = a.unsigned_abs();
	let b = b.unsigned_abs();
	(a / compute_gcd(a, b)).checked_mul(b)
}

impl<'a> Routine<FunctionContext<'a>> for Lcm {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Int64
	}

	fn return_type_of(&self, args: &[TypeSpec]) -> TypeSpec {
		divisor_result_type(args)
	}

	fn execute(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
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
				actual: TypeSpec::bare(args[0].get_type()),
			});
		}
		if !args[1].get_type().is_number() {
			return Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 1,
				expected: expected_types,
				actual: TypeSpec::bare(args[1].get_type()),
			});
		}
		let (Some(a), Some(b)) = (integer_to_i128(&args[0]), integer_to_i128(&args[1])) else {
			return Ok(Value::none_of(ValueType::Int64));
		};
		compute_lcm(a, b).and_then(|multiple| i64::try_from(multiple).ok()).map(Value::Int64).ok_or_else(|| {
			failed(
				ctx,
				format!(
					"the least common multiple of {a} and {b} is out of range for {}",
					ValueType::Int64
				),
			)
		})
	}
}

impl Function for Lcm {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(2)
	}
}
