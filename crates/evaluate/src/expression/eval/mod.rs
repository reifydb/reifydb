// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::ArrayRef;
use arrow_schema::FieldRef;
use reifydb_core::value::column::cast::cast_column_data;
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
	refuse_lost_scale(view, &target, fragment.clone())?;
	cast_column_data(ctx, view, target, fragment)
}

pub fn loses_scale(value: &Value, target: &ValueType) -> bool {
	matches!(
		(value, target.inner_type()),
		(Value::Decimal(decimal), ValueType::Decimal { scale, .. })
			if decimal.scale() > scale.value() && decimal.rescale(scale.value()).is_none()
	)
}

fn refuse_lost_scale(data: &ColumnView, target: &ValueType, fragment: impl LazyFragment) -> Result<(), ValueError> {
	match (data.get_type().inner_type(), target.inner_type()) {
		(
			ValueType::Decimal {
				scale: from,
				..
			},
			ValueType::Decimal {
				scale: to,
				..
			},
		) if from > to => data.iter().filter(|value| loses_scale(value, target)).try_for_each(|mut value| {
			let exact = TypeConstraint::unconstrained(ValueType::decimal(Precision::MAX, *to));
			exact.coerce(&mut value).map_err(|mut e| {
				e.0.fragment = fragment.fragment();
				e
			})
		}),
		_ => Ok(()),
	}
}

#[cfg(test)]
pub mod tests;
