// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::ArrayRef;
use arrow_schema::FieldRef;
use reifydb_core::value::column::cast::{cast_column_data, cast_scalar};
use reifydb_value::{
	error::ValueError,
	fragment::LazyFragment,
	value::{
		Value,
		column_view::ColumnView,
		constraint::{TypeConstraint, precision::Precision},
		value_type::ValueType,
	},
};

use crate::expression::context::EvalContext;

pub fn cast_for_write(
	ctx: &EvalContext,
	view: &ColumnView<'_>,
	target: ValueType,
	fragment: impl LazyFragment + Clone,
) -> Result<(FieldRef, ArrayRef), ValueError> {
	if scale_drops(&view.get_type(), &target) {
		view.iter().try_for_each(|value| refuse_lost_scale(value, &target, &fragment))?;
	}
	cast_column_data(ctx, view, target, fragment)
}

pub fn cast_value_for_write(
	ctx: &EvalContext,
	value: Value,
	from: &ValueType,
	target: ValueType,
	fragment: &impl LazyFragment,
) -> Result<Value, ValueError> {
	if scale_drops(from, &target) {
		refuse_lost_scale(value.clone(), &target, fragment)?;
	}
	cast_scalar(ctx, value, target, fragment)
}

pub fn loses_scale(value: &Value, target: &ValueType) -> bool {
	matches!(
		(value, target.inner_type()),
		(Value::Decimal(decimal), ValueType::Decimal { scale, .. })
			if decimal.scale() > scale.value() && decimal.rescale(scale.value()).is_none()
	)
}

fn scale_drops(from: &ValueType, target: &ValueType) -> bool {
	matches!(
		(from.inner_type(), target.inner_type()),
		(ValueType::Decimal { scale: from, .. }, ValueType::Decimal { scale: to, .. }) if from > to
	)
}

fn refuse_lost_scale(mut value: Value, target: &ValueType, fragment: &impl LazyFragment) -> Result<(), ValueError> {
	let ValueType::Decimal {
		scale,
		..
	} = target.inner_type()
	else {
		return Ok(());
	};
	if !loses_scale(&value, target) {
		return Ok(());
	}
	let exact = TypeConstraint::unconstrained(ValueType::decimal(Precision::MAX, *scale));
	exact.coerce(&mut value).map_err(|mut e| {
		e.0.fragment = fragment.fragment();
		e
	})
}

#[cfg(test)]
pub mod tests;
