// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::fmt::Display;

use arrow_array::ArrayRef;
use arrow_schema::FieldRef;
use reifydb_core::value::column::cast::{cast_column_data, convert::TargetConvert};
use reifydb_routine_abi::{broadcast::row_of, context::FunctionContext, error::RoutineError};
use reifydb_value::{
	fragment::Fragment,
	value::{
		column_view::{ColumnView, ViewData},
		container::wide_int_array,
		value_type::ValueType,
	},
};

pub(crate) fn read_i64(function: &Fragment, data: &ColumnView, row: usize) -> Result<Option<i64>, RoutineError> {
	narrow(function, data, row, ValueType::Int64, |value| i64::try_from(value).ok())
}

pub(crate) fn read_i32(function: &Fragment, data: &ColumnView, row: usize) -> Result<Option<i32>, RoutineError> {
	narrow(function, data, row, ValueType::Int32, |value| i32::try_from(value).ok())
}

fn narrow<T>(
	function: &Fragment,
	data: &ColumnView,
	row: usize,
	target: ValueType,
	fit: impl Fn(i128) -> Option<T>,
) -> Result<Option<T>, RoutineError> {
	let row = row_of(data.len(), row);
	if let ViewData::Uint128(container) = &data.data {
		return match wide_int_array::wide_at::<u128>(container, row) {
			None => Ok(None),
			Some(value) => i128::try_from(value)
				.ok()
				.and_then(&fit)
				.map(Some)
				.ok_or_else(|| out_of_range(function, value, target)),
		};
	}
	match wide_at(data, row) {
		None => Ok(None),
		Some(value) => fit(value).map(Some).ok_or_else(|| out_of_range(function, value, target)),
	}
}

fn wide_at(data: &ColumnView, row: usize) -> Option<i128> {
	match &data.data {
		ViewData::Int1(c) => c.values().get(row).map(|&v| v as i128),
		ViewData::Int16(c) => c.values().get(row).map(|&v| v as i128),
		ViewData::Int32(c) => c.values().get(row).map(|&v| v as i128),
		ViewData::Int64(c) => c.values().get(row).map(|&v| v as i128),
		ViewData::Int128(c) => wide_int_array::wide_at::<i128>(c, row),
		ViewData::Uint1(c) => c.values().get(row).map(|&v| v as i128),
		ViewData::Uint16(c) => c.values().get(row).map(|&v| v as i128),
		ViewData::Uint32(c) => c.values().get(row).map(|&v| v as i128),
		ViewData::Uint64(c) => c.values().get(row).map(|&v| v as i128),
		_ => None,
	}
}

fn out_of_range(function: &Fragment, value: impl Display, target: ValueType) -> RoutineError {
	RoutineError::FunctionExecutionFailed {
		function: function.clone(),
		reason: format!("{value} is out of range for {target}"),
	}
}

#[derive(Clone, Copy)]
pub(crate) enum CoerceMode {
	Error,
}

pub(crate) fn coerce_column(
	ctx: &FunctionContext,
	data: &ColumnView,
	target: ValueType,
	mode: CoerceMode,
) -> Result<(FieldRef, ArrayRef), RoutineError> {
	let fragment = &ctx.fragment;
	let cast = match mode {
		CoerceMode::Error => cast_column_data(
			TargetConvert {
				target: None,
			},
			data,
			target,
			fragment,
		)?,
	};
	Ok(cast)
}

pub(crate) fn all_rows_none(col: &ColumnView) -> bool {
	(0..col.len()).all(|i| !col.is_defined(i))
}

pub(crate) fn bare_type(data: &ColumnView) -> ValueType {
	match data.is_none() {
		true => ValueType::Any,
		false => data.get_type(),
	}
}

pub(crate) fn promote_pair(left: ValueType, right: ValueType) -> ValueType {
	match (left, right) {
		(ValueType::Any, other) => other,
		(other, ValueType::Any) => other,
		(left, right) => ValueType::promote(left, right),
	}
}

pub(crate) fn promote_all(types: impl IntoIterator<Item = ValueType>) -> ValueType {
	types.into_iter().reduce(promote_pair).unwrap_or(ValueType::Float64)
}

pub(crate) fn option_if_any_nullable(value_type: ValueType, args: &[(ValueType, bool)]) -> ValueType {
	if args.iter().any(|(_, nullable)| *nullable) && !value_type.is_option() {
		ValueType::Option(Box::new(value_type))
	} else {
		value_type
	}
}

pub(crate) fn kernel_type(value_type: &ValueType) -> ValueType {
	match value_type {
		ValueType::Option(inner) if **inner == ValueType::Any => ValueType::Any,
		other => other.clone(),
	}
}

pub(crate) fn promoted_return_type(args: &[(ValueType, bool)]) -> ValueType {
	let promoted = promote_all(args.iter().map(|(value_type, _)| kernel_type(value_type)));
	if promoted == ValueType::Any {
		return ValueType::Option(Box::new(ValueType::Any));
	}
	option_if_any_nullable(promoted, args)
}

#[cfg(test)]
mod tests;
