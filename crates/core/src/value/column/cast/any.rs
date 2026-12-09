// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::{Array, ArrayRef};
use arrow_schema::FieldRef;
use reifydb_value::{
	error::{TypeError, ValueError},
	fragment::LazyFragment,
	value::{
		Value,
		column_view::{ColumnView, ViewData},
		container::any_array,
		value_type::ValueType,
	},
};

use super::{cast_scalar, convert::Convert};
use crate::value::column::builder::ColumnBuilder;

pub fn from_any(
	ctx: impl Convert + Copy,
	data: &ColumnView,
	target: ValueType,
	lazy_fragment: impl LazyFragment,
) -> Result<(FieldRef, ArrayRef), ValueError> {
	let name = data.field.name();
	let any_container = match &data.data {
		ViewData::Any {
			container,
			..
		} => *container,
		_ => {
			return Err(TypeError::UnsupportedCast {
				from: data.get_type(),
				to: target,
				fragment: lazy_fragment.fragment(),
			}
			.into());
		}
	};

	let mut result = ColumnBuilder::with_capacity(target.clone(), any_container.len());
	for i in 0..any_container.len() {
		match any_array::get(any_container, i) {
			None => result.push_none(),
			Some(row) => result.try_push_value(any_value_to(
				ctx,
				&row,
				data.get_type(),
				target.clone(),
				&lazy_fragment,
			)?)?,
		}
	}
	Ok(result.finish(name))
}

pub(crate) fn any_value_to(
	ctx: impl Convert + Copy,
	value: &Value,
	from: ValueType,
	target: ValueType,
	lazy_fragment: &impl LazyFragment,
) -> Result<Value, ValueError> {
	let inner = value.unwrap_any();
	if matches!(inner, Value::Any(_) | Value::Type(_) | Value::List(_) | Value::Record(_) | Value::Tuple(_)) {
		return Err(TypeError::UnsupportedCast {
			from,
			to: target,
			fragment: lazy_fragment.fragment(),
		}
		.into());
	}
	cast_scalar(ctx, inner.clone(), target, lazy_fragment)
}
