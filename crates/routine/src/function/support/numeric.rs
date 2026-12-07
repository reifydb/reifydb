// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_routine_abi::error::RoutineError;
use reifydb_value::fragment::Fragment;

pub(crate) fn finite(function: &Fragment, value: f64) -> Result<f64, RoutineError> {
	let reason = if value.is_nan() {
		"result is not a number"
	} else if value.is_infinite() {
		"result is infinite"
	} else {
		return Ok(value);
	};
	Err(RoutineError::FunctionExecutionFailed {
		function: function.clone(),
		reason: reason.to_string(),
	})
}

pub(crate) fn finite_f32(function: &Fragment, value: f32) -> Result<f32, RoutineError> {
	finite(function, f64::from(value)).map(|_| value)
}
