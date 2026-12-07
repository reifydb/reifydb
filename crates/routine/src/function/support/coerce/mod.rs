// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::ArrayRef;
use arrow_schema::FieldRef;
use reifydb_core::value::column::cast::{cast_column_data, convert::TargetConvert};
use reifydb_routine_abi::{context::FunctionContext, error::RoutineError};
use reifydb_value::value::{column_view::ColumnView, value_type::ValueType};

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
