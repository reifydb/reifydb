// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use arrow_array::{Array, ArrayRef, make_array, new_null_array};
use arrow_buffer::NullBuffer;
use arrow_schema::{DataType, FieldRef};
use reifydb_value::{
	error::ValueError,
	util::bitmap,
	value::{
		column_view::{ColumnView, ViewData},
		container::{fixed_array, wide_int_array::wide_array},
		value_type::ValueType,
	},
};

use crate::value::batch::frame_error;

pub fn split_nulls(column: (FieldRef, ArrayRef)) -> Result<((FieldRef, ArrayRef), Option<NullBuffer>), ValueError> {
	let (field, array) = column;
	let keeps_own = {
		let view = ColumnView::try_from((&array, field.as_ref()))?;
		matches!(view.data, ViewData::Any { .. } | ViewData::Digest { .. } | ViewData::None { .. })
	};
	let nulls = match array.logical_nulls() {
		Some(nulls) => Some(nulls),
		None if field.is_nullable() => Some(NullBuffer::new_valid(array.len())),
		None => None,
	};
	if keeps_own || nulls.is_none() {
		return Ok(((field, array), nulls));
	}
	let data = array.to_data().into_builder().nulls(None).build().map_err(frame_error)?;
	let field = Arc::new(field.as_ref().clone().with_nullable(false));
	Ok(((field, make_array(data)), nulls))
}

pub fn with_nulls(column: (FieldRef, ArrayRef), nulls: NullBuffer) -> Result<(FieldRef, ArrayRef), ValueError> {
	let (field, array) = column;
	let len = array.len();
	assert_eq!(nulls.len(), len, "validity of {} rows does not match a column of {len} rows", nulls.len());
	let field = Arc::new(field.as_ref().clone().with_nullable(true));
	if array.data_type().is_null() {
		return Ok((field, array));
	}
	let nulls = match array.logical_nulls() {
		Some(existing) => bitmap::and_nulls(&existing, &nulls),
		None => nulls,
	};
	let data = array.to_data().into_builder().nulls(Some(nulls)).build().map_err(frame_error)?;
	Ok((field, make_array(data)))
}

pub fn none_filler(ty: &ValueType, data_type: &DataType) -> ArrayRef {
	match ty.inner_type() {
		ValueType::Int128 => {
			Arc::new(fixed_array::attach_nulls(wide_array([0i128]), Some(NullBuffer::new_null(1))))
		}
		_ => new_null_array(data_type, 1),
	}
}

#[cfg(test)]
mod tests;
