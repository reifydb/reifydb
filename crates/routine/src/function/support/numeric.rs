// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::ArrayRef;
use arrow_schema::FieldRef;
use reifydb_routine_abi::{broadcast::row_of, error::RoutineError};
use reifydb_value::{
	fragment::Fragment,
	value::{
		column_view::{ColumnView, ViewData},
		container::{decimal_array::decimal_at, wide_int_array::wide_at},
	},
};

pub(crate) fn numeric_to_f64(data: &ColumnView, i: usize) -> Option<f64> {
	let i = row_of(data.len(), i);
	match &data.data {
		ViewData::Int8(c) => c.values().get(i).map(|&v| v as f64),
		ViewData::Int16(c) => c.values().get(i).map(|&v| v as f64),
		ViewData::Int32(c) => c.values().get(i).map(|&v| v as f64),
		ViewData::Int64(c) => c.values().get(i).map(|&v| v as f64),
		ViewData::Int128(c) => wide_at::<i128>(c, i).map(|v| v as f64),
		ViewData::Uint8(c) => c.values().get(i).map(|&v| v as f64),
		ViewData::Uint16(c) => c.values().get(i).map(|&v| v as f64),
		ViewData::Uint32(c) => c.values().get(i).map(|&v| v as f64),
		ViewData::Uint64(c) => c.values().get(i).map(|&v| v as f64),
		ViewData::Uint128(c) => wide_at::<u128>(c, i).map(|v| v as f64),
		ViewData::Float32(c) => c.values().get(i).map(|&v| v as f64),
		ViewData::Float64(c) => c.values().get(i).copied(),
		ViewData::Decimal(c) => decimal_at(c, i).map(|v| v.to_f64()),
		_ => None,
	}
}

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

pub(crate) fn finite_column(
	function: &Fragment,
	column: (FieldRef, ArrayRef),
) -> Result<(FieldRef, ArrayRef), RoutineError> {
	{
		let view = ColumnView::try_from(&column)?;
		match &view.data {
			ViewData::Float32(c) => {
				for (row, &value) in c.values().iter().enumerate() {
					if view.is_defined(row) {
						finite_f32(function, value)?;
					}
				}
			}
			ViewData::Float64(c) => {
				for (row, &value) in c.values().iter().enumerate() {
					if view.is_defined(row) {
						finite(function, value)?;
					}
				}
			}
			_ => {}
		}
	}
	Ok(column)
}
