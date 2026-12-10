// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::fmt::Display;

use reifydb_routine_abi::error::RoutineError;
use reifydb_value::{
	fragment::Fragment,
	value::{
		Value,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};

pub(crate) const INTEGER_TYPES: [ValueType; 10] = [
	ValueType::Int8,
	ValueType::Int16,
	ValueType::Int32,
	ValueType::Int64,
	ValueType::Int128,
	ValueType::Uint8,
	ValueType::Uint16,
	ValueType::Uint32,
	ValueType::Uint64,
	ValueType::Uint128,
];

pub(crate) fn ensure_integer(function: &Fragment, argument_index: usize, value: &Value) -> Result<(), RoutineError> {
	match value {
		Value::Uint128(_) => Ok(()),
		other => wide(function, argument_index, other).map(|_| ()),
	}
}

pub(crate) fn integer_i64(function: &Fragment, argument_index: usize, value: &Value) -> Result<i64, RoutineError> {
	narrow(function, argument_index, value, ValueType::Int64, |wide| i64::try_from(wide).ok())
}

pub(crate) fn integer_i32(function: &Fragment, argument_index: usize, value: &Value) -> Result<i32, RoutineError> {
	narrow(function, argument_index, value, ValueType::Int32, |wide| i32::try_from(wide).ok())
}

fn narrow<T>(
	function: &Fragment,
	argument_index: usize,
	value: &Value,
	target: ValueType,
	fit: impl Fn(i128) -> Option<T>,
) -> Result<T, RoutineError> {
	let signed = match value {
		Value::Uint128(unsigned) => {
			i128::try_from(*unsigned).map_err(|_| out_of_range(function, unsigned, target.clone()))?
		}
		other => wide(function, argument_index, other)?,
	};
	fit(signed).ok_or_else(|| out_of_range(function, signed, target))
}

fn wide(function: &Fragment, argument_index: usize, value: &Value) -> Result<i128, RoutineError> {
	match value {
		Value::Int8(v) => Ok(*v as i128),
		Value::Int16(v) => Ok(*v as i128),
		Value::Int32(v) => Ok(*v as i128),
		Value::Int64(v) => Ok(*v as i128),
		Value::Int128(v) => Ok(*v),
		Value::Uint8(v) => Ok(*v as i128),
		Value::Uint16(v) => Ok(*v as i128),
		Value::Uint32(v) => Ok(*v as i128),
		Value::Uint64(v) => Ok(*v as i128),
		other => Err(RoutineError::FunctionInvalidArgumentType {
			function: function.clone(),
			argument_index,
			expected: INTEGER_TYPES.to_vec(),
			actual: TypeSpec::bare(other.get_type()),
		}),
	}
}

fn out_of_range(function: &Fragment, value: impl Display, target: ValueType) -> RoutineError {
	RoutineError::FunctionExecutionFailed {
		function: function.clone(),
		reason: format!("{value} is out of range for {target}"),
	}
}
