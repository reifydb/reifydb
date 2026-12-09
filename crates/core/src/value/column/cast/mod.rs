// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod any;
pub mod blob;
pub mod boolean;
pub mod convert;
pub mod error;
pub mod number;
pub mod temporal;
pub mod text;
pub mod uuid;

use std::sync::Arc;

use arrow_array::{Array, ArrayRef, BooleanArray, UInt32Array};
use arrow_buffer::NullBuffer;
use arrow_schema::FieldRef;
use arrow_select::{filter::filter, take::take};
use reifydb_value::{
	error::{TypeError, ValueError},
	fragment::{Fragment, LazyFragment},
	value::{
		Value,
		column_view::{ColumnView, ViewData},
		value_type::ValueType,
	},
};

use self::{
	convert::{Convert, TargetConvert},
	uuid::{to_uuid, value_to_uuid},
};
use crate::value::{
	batch::frame_error,
	column::{
		factory::none_typed,
		nulls::{split_nulls, with_nulls},
	},
};

pub fn cast_value(value: Value, target: &ValueType) -> Result<Value, ValueError> {
	if value.get_type() == *target {
		return Ok(value);
	}
	let display = value.to_string();
	cast_scalar(
		TargetConvert {
			target: None,
		},
		value,
		target.clone(),
		&|| Fragment::internal(display.clone()),
	)
}

pub fn cast_scalar(
	ctx: impl Convert + Copy,
	value: Value,
	target: ValueType,
	lazy_fragment: &impl LazyFragment,
) -> Result<Value, ValueError> {
	if value.get_type() == target {
		return Ok(value);
	}
	if let Value::None {
		..
	} = value
	{
		return Ok(Value::none_of(none_type(target)));
	}
	if let ValueType::Option(inner) = target {
		return cast_scalar(ctx, value, *inner, lazy_fragment);
	}
	if matches!(value, Value::Any(_) | Value::Type(_) | Value::List(_) | Value::Record(_) | Value::Tuple(_)) {
		if target == ValueType::Any {
			return Ok(Value::Any(Box::new(value)));
		}
		return any::any_value_to(ctx, &value, ValueType::Any, target, lazy_fragment);
	}
	let source = value.get_type();
	match &target {
		t if t.is_number() => number::value_to_number(&ctx, &value, target.clone(), lazy_fragment),
		t if t.is_blob() => blob::value_to_blob(&value, lazy_fragment),
		t if t.is_bool() => boolean::value_to_bool(&value, lazy_fragment),
		t if t.is_utf8() => text::value_to_text(&value, lazy_fragment),
		t if t.is_temporal() => temporal::value_to_temporal(&value, target.clone(), lazy_fragment),
		ValueType::IdentityId => value_to_uuid(&value, target.clone(), lazy_fragment),
		_ if source == ValueType::IdentityId => value_to_uuid(&value, target.clone(), lazy_fragment),
		t if t.is_uuid() || source.is_uuid() => value_to_uuid(&value, target.clone(), lazy_fragment),
		_ => Err(TypeError::UnsupportedCast {
			from: source,
			to: target.clone(),
			fragment: lazy_fragment.fragment(),
		}
		.into()),
	}
}

pub fn cast_column_data(
	ctx: impl Convert + Copy,
	data: &ColumnView,
	target: ValueType,
	lazy_fragment: impl LazyFragment + Clone,
) -> Result<(FieldRef, ArrayRef), ValueError> {
	cast_column_data_inner(ctx, data, target, &|| lazy_fragment.fragment())
}

fn cast_column_data_inner(
	ctx: impl Convert + Copy,
	data: &ColumnView,
	target: ValueType,
	lazy_fragment: &dyn Fn() -> Fragment,
) -> Result<(FieldRef, ArrayRef), ValueError> {
	if data.get_type() == target {
		return Ok(owned_column(data));
	}
	if data.is_nullable() && !keeps_own_nulls(data) {
		let total_len = data.len();
		let nulls = data.logical_nulls().unwrap_or_else(|| NullBuffer::new_valid(total_len));
		let inner_target = match &target {
			ValueType::Option(t) => t.as_ref().clone(),
			other => other.clone(),
		};
		let defined_count = total_len - nulls.null_count();

		if defined_count == 0 {
			return Ok(none_typed(data.field.name(), inner_target, total_len));
		}

		let (inner, _) = split_nulls(owned_column(data))?;

		if defined_count < total_len {
			let compacted = compact(&inner, &nulls)?;
			let cast_compacted = cast_column_data_inner(
				ctx,
				&ColumnView::try_from(&compacted)?,
				inner_target,
				lazy_fragment,
			)?;
			return expand(cast_compacted, &nulls);
		}

		let cast_inner =
			cast_column_data_inner(ctx, &ColumnView::try_from(&inner)?, inner_target, lazy_fragment)?;
		return match cast_inner.0.is_nullable() {
			true => Ok(cast_inner),
			false => with_nulls(cast_inner, nulls),
		};
	}

	if let ValueType::Option(inner_target) = &target {
		let cast_inner = cast_column_data_inner(ctx, data, *inner_target.clone(), lazy_fragment)?;
		return match cast_inner.0.is_nullable() {
			true => Ok(cast_inner),
			false => {
				let len = cast_inner.1.len();
				with_nulls(cast_inner, NullBuffer::new_valid(len))
			}
		};
	}

	let object_type = match data.get_type() {
		ValueType::Option(inner) if keeps_own_nulls(data) => *inner,
		other => other,
	};
	if target == object_type {
		return Ok(owned_column(data));
	}
	match (&object_type, &target) {
		(ValueType::Any, _) => any::from_any(ctx, data, target, lazy_fragment),
		(_, t) if t.is_number() => number::to_number(ctx, data, target, lazy_fragment),
		(_, t) if t.is_blob() => blob::to_blob(data, lazy_fragment),
		(_, t) if t.is_bool() => boolean::to_boolean(data, lazy_fragment),
		(_, t) if t.is_utf8() => text::to_text(data, lazy_fragment),
		(_, t) if t.is_temporal() => temporal::to_temporal(data, target, lazy_fragment),
		(_, ValueType::IdentityId) => to_uuid(data, target, lazy_fragment),
		(ValueType::IdentityId, _) => to_uuid(data, target, lazy_fragment),
		(_, t) if t.is_uuid() => to_uuid(data, target, lazy_fragment),
		(source, t) if source.is_uuid() || t.is_uuid() => to_uuid(data, target, lazy_fragment),
		_ => Err(TypeError::UnsupportedCast {
			from: object_type,
			to: target,
			fragment: lazy_fragment.fragment(),
		}
		.into()),
	}
}

fn none_type(target: ValueType) -> ValueType {
	match target {
		ValueType::Option(inner) => none_type(*inner),
		ValueType::Tuple(_) => ValueType::Any,
		other => other,
	}
}

fn keeps_own_nulls(data: &ColumnView) -> bool {
	matches!(data.data, ViewData::Any { .. } | ViewData::Digest { .. })
}

fn owned_column(data: &ColumnView) -> (FieldRef, ArrayRef) {
	(Arc::new(data.field.clone()), data.array().slice(0, data.len()))
}

fn compact(column: &(FieldRef, ArrayRef), nulls: &NullBuffer) -> Result<(FieldRef, ArrayRef), ValueError> {
	let predicate = BooleanArray::new(nulls.inner().clone(), None);
	let array = filter(column.1.as_ref(), &predicate).map_err(frame_error)?;
	Ok((column.0.clone(), array))
}

fn expand(column: (FieldRef, ArrayRef), nulls: &NullBuffer) -> Result<(FieldRef, ArrayRef), ValueError> {
	let mut src_idx = 0u32;
	let picks: UInt32Array = (0..nulls.len())
		.map(|i| match nulls.is_valid(i) {
			true => {
				src_idx += 1;
				Some(src_idx - 1)
			}
			false => None,
		})
		.collect();
	let (field, array) = column;
	let array = take(array.as_ref(), &picks, None).map_err(frame_error)?;
	Ok((Arc::new(field.as_ref().clone().with_nullable(true)), array))
}

#[cfg(test)]
mod tests;
