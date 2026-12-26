// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::fmt::Display;

use reifydb_routine_abi::error::RoutineError;
use reifydb_value::{
	fragment::Fragment,
	value::{TEXT_BYTES_MAX, Value, value_type::ValueType},
};

pub(crate) fn text_capacity(function: &Fragment, bytes: Option<usize>) -> Result<usize, RoutineError> {
	bytes.filter(|bytes| *bytes <= TEXT_BYTES_MAX).ok_or_else(|| text_too_large(function))
}

pub(crate) fn text_too_large(function: &Fragment) -> RoutineError {
	RoutineError::FunctionExecutionFailed {
		function: function.clone(),
		reason: too_large(),
	}
}

pub(crate) fn check_text_bytes(bytes: usize) -> Result<(), String> {
	match bytes <= TEXT_BYTES_MAX {
		true => Ok(()),
		false => Err(too_large()),
	}
}

fn too_large() -> String {
	format!("the result would be larger than {TEXT_BYTES_MAX} bytes")
}

pub(crate) fn case_bytes<I: Iterator<Item = char>>(text: &str, case: impl Fn(char) -> I) -> usize {
	match text.is_ascii() {
		true => text.len(),
		false => text.chars().flat_map(case).map(char::len_utf8).sum(),
	}
}

pub(crate) fn is_integer(value: &Value) -> bool {
	matches!(
		value,
		Value::Int8(_)
			| Value::Int16(_) | Value::Int32(_)
			| Value::Int64(_) | Value::Int128(_)
			| Value::Uint8(_) | Value::Uint16(_)
			| Value::Uint32(_) | Value::Uint64(_)
			| Value::Uint128(_)
	)
}

pub(crate) fn value_i64(function: &Fragment, value: &Value) -> Result<Option<i64>, RoutineError> {
	narrow(function, value, ValueType::Int64, |wide| i64::try_from(wide).ok())
}

pub(crate) fn value_i32(function: &Fragment, value: &Value) -> Result<Option<i32>, RoutineError> {
	narrow(function, value, ValueType::Int32, |wide| i32::try_from(wide).ok())
}

fn narrow<T>(
	function: &Fragment,
	value: &Value,
	target: ValueType,
	fit: impl Fn(i128) -> Option<T>,
) -> Result<Option<T>, RoutineError> {
	if let Value::Uint128(wide) = value {
		return i128::try_from(*wide)
			.ok()
			.and_then(&fit)
			.map(Some)
			.ok_or_else(|| out_of_range(function, wide, target));
	}
	match wide(value) {
		None => Ok(None),
		Some(wide) => fit(wide).map(Some).ok_or_else(|| out_of_range(function, wide, target)),
	}
}

fn wide(value: &Value) -> Option<i128> {
	match value {
		Value::Int8(v) => Some(*v as i128),
		Value::Int16(v) => Some(*v as i128),
		Value::Int32(v) => Some(*v as i128),
		Value::Int64(v) => Some(*v as i128),
		Value::Int128(v) => Some(*v),
		Value::Uint8(v) => Some(*v as i128),
		Value::Uint16(v) => Some(*v as i128),
		Value::Uint32(v) => Some(*v as i128),
		Value::Uint64(v) => Some(*v as i128),
		_ => None,
	}
}

fn out_of_range(function: &Fragment, value: impl Display, target: ValueType) -> RoutineError {
	RoutineError::FunctionExecutionFailed {
		function: function.clone(),
		reason: format!("{value} is out of range for {target}"),
	}
}
